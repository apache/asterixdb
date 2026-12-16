/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.asterix.column.metadata.schema;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

import org.apache.asterix.column.metadata.schema.collection.AbstractCollectionSchemaNode;

/**
 * Counts what a columnar index's flushes do to keep an unbounded field-name set from turning into unbounded columns
 * (collapses and promotions), and records the shape of its schema, for an extension to publish as metrics.
 * <p>
 * Each index's column manager keeps one, which adds every event to the node's totals ({@link #node()}) as well. The
 * node's totals only ever grow; an index's counts live as long as its column manager, so they start again from zero
 * when the index is reopened. The node's totals are per JVM: a node controller running alone in its JVM, as it does
 * in a deployment, has totals of its own, while node controllers that share a JVM share them.
 * <p>
 * Counts are of decisions as they are made. A flush that fails after deciding has its schema rolled back, and makes
 * the decision again later, so each attempt counts. A decision held only in memory -- that a collapsed node's keys
 * rotate -- is made again after a restart, so it counts again then.
 * <p>
 * Written by the flush of the index, read from any thread.
 */
public final class ColumnSchemaStats {
    private static final ColumnSchemaStats NODE = new ColumnSchemaStats(null);
    /** For schemas that are not an index's, such as the copy that sizes a flush's pages: counts nowhere. */
    private static final ColumnSchemaStats DETACHED = new ColumnSchemaStats(null);

    private final ColumnSchemaStats parent;
    private final Map<CollapseTrigger, LongAdder> collapses = new EnumMap<>(CollapseTrigger.class);
    private final LongAdder keysPromoted = new LongAdder();
    private final LongAdder promotionStopped = new LongAdder();
    private final LongAdder promotionCapped = new LongAdder();
    private volatile int columns;
    private volatile int collapsedObjects;
    private volatile int schemaBytes;

    private ColumnSchemaStats(ColumnSchemaStats parent) {
        this.parent = parent;
        for (CollapseTrigger trigger : CollapseTrigger.values()) {
            if (trigger.isDetected()) {
                collapses.put(trigger, new LongAdder());
            }
        }
    }

    /** This node's totals, over all its columnar indexes. Their schema shape is not kept: see {@link #forIndex}. */
    public static ColumnSchemaStats node() {
        return NODE;
    }

    /** New counts for one index, which also add to the node's totals. */
    public static ColumnSchemaStats forIndex() {
        return new ColumnSchemaStats(NODE);
    }

    /** Counts for a schema that is not an index's: they add to nothing and are never read. */
    public static ColumnSchemaStats detached() {
        return DETACHED;
    }

    void onCollapse(CollapseTrigger trigger) {
        LongAdder count = collapses.get(trigger);
        if (count == null || this == DETACHED) {
            return;
        }
        count.increment();
        if (parent != null) {
            parent.onCollapse(trigger);
        }
    }

    void onKeyPromoted() {
        if (this == DETACHED) {
            return;
        }
        keysPromoted.increment();
        if (parent != null) {
            parent.onKeyPromoted();
        }
    }

    void onPromotionStopped() {
        if (this == DETACHED) {
            return;
        }
        promotionStopped.increment();
        if (parent != null) {
            parent.onPromotionStopped();
        }
    }

    void onPromotionCapped() {
        if (this == DETACHED) {
            return;
        }
        promotionCapped.increment();
        if (parent != null) {
            parent.onPromotionCapped();
        }
    }

    /**
     * Records the shape of the index's schema: its column count, its size as stored in each component it is written
     * to (before any compression), and how many of its object nodes have collapsed (have a map). Called whenever the
     * schema is serialized after a change, when it is loaded, and when a flush rolls it back, so it describes the
     * schema the index's next flush starts from or is building.
     */
    public void onSchema(int columns, int schemaBytes, ObjectSchemaNode root, ObjectSchemaNode metaRoot) {
        if (this == DETACHED || parent == null) {
            return;
        }
        this.columns = columns;
        this.schemaBytes = schemaBytes;
        this.collapsedObjects = countCollapsed(root) + countCollapsed(metaRoot);
    }

    /** Collapses decided by {@code trigger}; zero for one the detector does not decide. */
    public long getCollapses(CollapseTrigger trigger) {
        LongAdder count = collapses.get(trigger);
        return count == null ? 0 : count.sum();
    }

    /** Keys promoted out of collapsed object nodes into columns of their own. */
    public long getKeysPromoted() {
        return keysPromoted.sum();
    }

    /** Collapsed object nodes that stopped promoting keys, because the keys they promoted went cold. */
    public long getPromotionStopped() {
        return promotionStopped.sum();
    }

    /**
     * Collapsed object nodes that stopped promoting keys because they reached
     * {@link CollapseDetectorSettings#promoteMaxTotal}. A node is counted as the decision that reaches the cap is made,
     * so one that was already at it when its index opened is not counted again.
     */
    public long getPromotionCapped() {
        return promotionCapped.sum();
    }

    /** Columns in the index's schema; zero for the node's totals. */
    public int getColumns() {
        return columns;
    }

    /** Bytes the index's serialized schema takes in each component, uncompressed; zero for the node's totals. */
    public int getSchemaBytes() {
        return schemaBytes;
    }

    /** Collapsed object nodes in the index's schema; zero for the node's totals. */
    public int getCollapsedObjects() {
        return collapsedObjects;
    }

    static int countCollapsed(AbstractSchemaNode node) {
        if (node instanceof ObjectSchemaNode object) {
            int count = object.isMapified() ? 1 : 0;
            for (AbstractSchemaNode child : object.getChildren()) {
                count += countCollapsed(child);
            }
            return count;
        }
        if (node instanceof UnionSchemaNode union) {
            int count = 0;
            for (AbstractSchemaNode child : union.getChildren().values()) {
                count += countCollapsed(child);
            }
            return count;
        }
        if (node instanceof AbstractCollectionSchemaNode collection) {
            return countCollapsed(collection.getItemNode());
        }
        return 0;
    }
}
