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
package org.apache.asterix.column.test.explosion;

import static org.junit.Assert.assertEquals;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.asterix.column.metadata.schema.CollapseTrigger;
import org.apache.asterix.column.metadata.schema.ColumnSchemaStats;
import org.apache.asterix.column.operation.lsm.flush.FlushColumnMetadata;
import org.apache.asterix.common.config.StorageProperties.Option;
import org.junit.After;
import org.junit.Test;

/**
 * What an index's {@link ColumnSchemaStats} counts: one event per collapse and promotion decided by its flushes, none
 * for the copy of the schema that sizes a flush's pages, and the shape of the schema it ends up with. Each event is
 * also added to the node's totals; those are shared by every test in the JVM, so only their growth is checked.
 */
public class ColumnSchemaStatsTest {
    private static final int LATE_START = 200;

    @After
    public void restore() {
        CollapseSettings.reset();
    }

    /**
     * Every document carries a fresh key, so the root collapses; then a key a day arrives, each promoted while its day
     * lasts, until two promoted days have gone cold and the root stops promoting.
     */
    @Test
    public void countsACollapseItsPromotionsAndTheirStop() throws Exception {
        CollapseSettings.install(CollapseSettings.lowered(16, 1));
        Snapshot nodeBefore = Snapshot.of(ColumnSchemaStats.node());
        ColumnSchemaStats stats = ColumnSchemaStats.forIndex();
        ColumnFlushHarness harness = new ColumnFlushHarness();
        int fileId = harness.createFile();
        FlushColumnMetadata md = harness.freshMetadata(fileId);
        md.setSchemaStats(stats);
        harness.writeComponentWith(md, fileId, records(0, LATE_START));
        for (int f = 0; f < 12; f++) {
            harness.writeNextComponent(md, records(LATE_START + f * 100, 100));
        }

        Snapshot index = Snapshot.of(stats);
        assertEquals("the root collapses once", 1, index.collapses());
        assertEquals("the first two days are promoted", 2, stats.getKeysPromoted());
        assertEquals("promotion stops once, when both go cold", 1, stats.getPromotionStopped());
        assertEquals(1, stats.getCollapsedObjects());
        assertEquals(md.getNumberOfColumns(), stats.getColumns());
        assertEquals("the node's totals grow by the index's counts", index,
                Snapshot.of(ColumnSchemaStats.node()).minus(nodeBefore));
    }

    /**
     * Once the root has collapsed, ten keys arrive in every document, and the cap is three: the root promotes three and
     * is counted as capped once, however many later flushes still find the other seven dense.
     */
    @Test
    public void countsReachingThePromotionCapOnce() throws Exception {
        Map<Option, Object> settings = new HashMap<>(CollapseSettings.lowered(16, 1));
        settings.put(Option.STORAGE_COLUMN_COLLAPSE_PROMOTE_MAX_TOTAL, 3);
        CollapseSettings.install(settings);
        Snapshot nodeBefore = Snapshot.of(ColumnSchemaStats.node());
        ColumnSchemaStats stats = ColumnSchemaStats.forIndex();
        ColumnFlushHarness harness = new ColumnFlushHarness();
        int fileId = harness.createFile();
        FlushColumnMetadata md = harness.freshMetadata(fileId);
        md.setSchemaStats(stats);
        harness.writeComponentWith(md, fileId, denseRecords(0, LATE_START));
        for (int f = 0; f < 4; f++) {
            harness.writeNextComponent(md, denseRecords(LATE_START + f * 600, 600));
        }

        Snapshot index = Snapshot.of(stats);
        assertEquals("the root collapses once", 1, index.collapses());
        assertEquals("three keys are promoted, the cap", 3, stats.getKeysPromoted());
        assertEquals("the cap is reached once", 1, stats.getPromotionCapped());
        assertEquals("a capped node has not stopped for rotating keys", 0, stats.getPromotionStopped());
        assertEquals("the node's totals grow by the index's counts", index,
                Snapshot.of(ColumnSchemaStats.node()).minus(nodeBefore));
    }

    /**
     * Through an index: its column manager hands its counts to the flush metadata it activates, and the shape of the
     * schema survives a restart, which rebuilds that metadata from the newest component.
     */
    @Test
    public void anIndexCountsThroughItsColumnManager() throws Exception {
        CollapseSettings.install(CollapseSettings.lowered(16, 1));
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            lsm.insert(records(0, LATE_START));
            lsm.flush();
            ColumnSchemaStats stats = lsm.schemaStats();
            assertEquals("the root collapses once", 1, Snapshot.of(stats).collapses());
            assertEquals(1, stats.getCollapsedObjects());
            int columns = stats.getColumns();
            assertEquals(lsm.newestSchema().getNumberOfColumns(), columns);

            lsm.restart();
            assertEquals(1, Snapshot.of(stats).collapses());
            assertEquals(1, stats.getCollapsedObjects());
            assertEquals(columns, stats.getColumns());
        }
    }

    /** One document wide enough to mint a whole fast streak's names collapses its object at once. */
    @Test
    public void countsAWideDocumentByItsTrigger() throws Exception {
        CollapseSettings.install(Map.of(Option.STORAGE_COLUMN_COLLAPSE_MIN_CHILDREN, 16,
                Option.STORAGE_COLUMN_COLLAPSE_WINDOW_DOCUMENTS, 1000, Option.STORAGE_COLUMN_COLLAPSE_WINDOW_NEW_NAMES,
                4, Option.STORAGE_COLUMN_COLLAPSE_WINDOW_MAX_NEW_NAMES, 32,
                Option.STORAGE_COLUMN_COLLAPSE_GROWING_WINDOWS, 2));
        ColumnSchemaStats stats = ColumnSchemaStats.forIndex();
        ColumnFlushHarness harness = new ColumnFlushHarness();
        int fileId = harness.createFile();
        FlushColumnMetadata md = harness.freshMetadata(fileId);
        md.setSchemaStats(stats);
        StringBuilder document = new StringBuilder("{\"id\": 0, \"linked_users\": {");
        for (int k = 0; k < 5000; k++) {
            document.append(k == 0 ? "" : ", ").append("\"u").append(k).append("\": ").append(k);
        }
        harness.writeComponentWith(md, fileId, List.of(document.append("}}").toString()));

        assertEquals(1, stats.getCollapses(CollapseTrigger.WIDE_WINDOW));
        assertEquals(1, Snapshot.of(stats).collapses());
        assertEquals(1, stats.getCollapsedObjects());
        assertEquals(md.getNumberOfColumns(), stats.getColumns());
    }

    /** A schema that was never given an index's counts counts nowhere, the node's totals included. */
    @Test
    public void aSchemaWithoutStatsCountsNothing() throws Exception {
        CollapseSettings.install(CollapseSettings.lowered(16, 1));
        Snapshot nodeBefore = Snapshot.of(ColumnSchemaStats.node());
        ColumnFlushHarness harness = new ColumnFlushHarness();
        int fileId = harness.createFile();
        FlushColumnMetadata md = harness.freshMetadata(fileId);
        harness.writeComponentWith(md, fileId, records(0, LATE_START));

        assertEquals(nodeBefore, Snapshot.of(ColumnSchemaStats.node()));
        assertEquals(0, Snapshot.of(ColumnSchemaStats.detached()).collapses());
    }

    /** {@code count} documents from {@code from}, each with its id and a fresh key, and a key a day from LATE_START. */
    private static List<String> records(int from, int count) {
        List<String> lines = new ArrayList<>();
        for (int d = from; d < from + count; d++) {
            lines.add("{\"id\": " + d + ", \"k" + d + "\": " + d
                    + (d >= LATE_START ? ", \"day" + d / 100 + "\": " + d : "") + "}");
        }
        return lines;
    }

    /** {@code count} documents from {@code from}, each with its id and a fresh key, and ten dense keys from LATE_START. */
    private static List<String> denseRecords(int from, int count) {
        List<String> lines = new ArrayList<>();
        for (int d = from; d < from + count; d++) {
            StringBuilder sb =
                    new StringBuilder("{\"id\": ").append(d).append(", \"k").append(d).append("\": ").append(d);
            for (int h = 0; d >= LATE_START && h < 10; h++) {
                sb.append(", \"hot").append(h).append("\": ").append(d);
            }
            lines.add(sb.append('}').toString());
        }
        return lines;
    }

    private record Snapshot(long rate, long wideWindow, long sparsity, long growingChildren, long promoted,
            long stopped, long capped) {
        static Snapshot of(ColumnSchemaStats stats) {
            return new Snapshot(stats.getCollapses(CollapseTrigger.RATE),
                    stats.getCollapses(CollapseTrigger.WIDE_WINDOW), stats.getCollapses(CollapseTrigger.SPARSITY),
                    stats.getCollapses(CollapseTrigger.GROWING_CHILDREN), stats.getKeysPromoted(),
                    stats.getPromotionStopped(), stats.getPromotionCapped());
        }

        long collapses() {
            return rate + wideWindow + sparsity + growingChildren;
        }

        Snapshot minus(Snapshot other) {
            return new Snapshot(rate - other.rate, wideWindow - other.wideWindow, sparsity - other.sparsity,
                    growingChildren - other.growingChildren, promoted - other.promoted, stopped - other.stopped,
                    capped - other.capped);
        }
    }
}
