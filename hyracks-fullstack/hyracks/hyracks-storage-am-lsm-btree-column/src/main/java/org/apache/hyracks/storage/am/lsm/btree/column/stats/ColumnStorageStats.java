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
package org.apache.hyracks.storage.am.lsm.btree.column.stats;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

import org.apache.hyracks.storage.am.lsm.common.api.ILSMIOOperation.LSMIOOperationType;

/**
 * Node-wide counts of how columnar indexes are read and written, for an extension to publish as metrics.
 * <p>
 * Reads are those of queries only: merges read every column of every mega-leaf node, which would swamp what pruning
 * and projection save the queries. Writes are the time spent turning rows into columns, apart from page I/O and
 * waits for column buffers.
 * <p>
 * Totals only ever grow, and are per JVM: node controllers that share a JVM share them.
 */
public final class ColumnStorageStats {
    /** What a query did with a mega-leaf node it reached. */
    public enum LeafOutcome {
        /** Its columns were read. */
        READ,
        /** Skipped from page zero alone, its min/max values ruling out the query's filter. */
        SKIPPED_MIN_MAX,
        /** Skipped after reading the filter's columns, no value in them matching. */
        SKIPPED_VALUE_FILTER
    }

    private static final Map<LeafOutcome, LongAdder> LEAVES = adders(LeafOutcome.class);
    private static final LongAdder PAGES_READ = new LongAdder();
    private static final LongAdder PAGES_SKIPPED = new LongAdder();
    private static final Map<LSMIOOperationType, LongAdder> TRANSFORM_NANOS = adders(LSMIOOperationType.class);
    private static final Map<LSMIOOperationType, LongAdder> TRANSFORM_TUPLES = adders(LSMIOOperationType.class);

    private ColumnStorageStats() {
    }

    private static <E extends Enum<E>> Map<E, LongAdder> adders(Class<E> type) {
        Map<E, LongAdder> map = new EnumMap<>(type);
        for (E e : type.getEnumConstants()) {
            map.put(e, new LongAdder());
        }
        return map;
    }

    /** Records a query reaching a mega-leaf node and doing {@code outcome} with it. */
    public static void onLeaf(LeafOutcome outcome) {
        LEAVES.get(outcome).increment();
    }

    /** Records the pages of a mega-leaf node a query read: those it {@code read} and those it {@code skipped}. */
    public static void onLeafPages(int read, int skipped) {
        PAGES_READ.add(read);
        PAGES_SKIPPED.add(skipped);
    }

    /**
     * Records the time a bulkload spent turning {@code tuples} rows into columns.
     *
     * @param operation the operation the bulkload writes a component for
     * @param nanos     time spent, in nanoseconds
     * @param tuples    rows written
     */
    public static void onTransform(LSMIOOperationType operation, long nanos, long tuples) {
        TRANSFORM_NANOS.get(operation).add(nanos);
        TRANSFORM_TUPLES.get(operation).add(tuples);
    }

    /** Mega-leaf nodes queries reached, by what they did with them. */
    public static long getLeaves(LeafOutcome outcome) {
        return LEAVES.get(outcome).sum();
    }

    /** Pages of the mega-leaf nodes queries read (page zero and the columns' pages they pinned). */
    public static long getPagesRead() {
        return PAGES_READ.sum();
    }

    /** Pages of the mega-leaf nodes queries read that held only columns the queries did not project. */
    public static long getPagesSkipped() {
        return PAGES_SKIPPED.sum();
    }

    /** Nanoseconds bulkloads for {@code operation} spent turning rows into columns. */
    public static long getTransformNanos(LSMIOOperationType operation) {
        return TRANSFORM_NANOS.get(operation).sum();
    }

    /** Rows bulkloads for {@code operation} turned into columns. */
    public static long getTransformTuples(LSMIOOperationType operation) {
        return TRANSFORM_TUPLES.get(operation).sum();
    }
}
