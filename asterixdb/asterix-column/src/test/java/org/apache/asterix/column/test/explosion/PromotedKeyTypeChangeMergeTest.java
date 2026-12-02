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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;

import org.apache.asterix.column.metadata.schema.ObjectSchemaNode;
import org.apache.asterix.column.metadata.schema.UnionSchemaNode;
import org.apache.asterix.column.operation.lsm.flush.FlushColumnMetadata;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.IAType;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A key promoted out of a collapsed object node later receives values of another type, so its column becomes a union.
 * Merges of components written before and after that change must keep every record's value where it was written:
 * an older record's bigint must not read back as a newer record's string.
 */
public class PromotedKeyTypeChangeMergeTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int BATCH = 1000;
    private static final ARecordType ITEMS_P40;
    static {
        ARecordType items = new ARecordType("items", new String[] { "p40" }, new IAType[] { BuiltinType.ANY }, true);
        ITEMS_P40 =
                new ARecordType("ALL", new String[] { "id", "items" }, new IAType[] { BuiltinType.ANY, items }, true);
    }

    @Before
    public void configure() {
        CollapseSettings.install();
    }

    @After
    public void restore() {
        CollapseSettings.reset();
    }

    /**
     * Ten batches with p40 a bigint, merged, then five with p40 a string, each followed by a merge of everything:
     * every merge after the first string batch combines components of both types.
     */
    @Test
    public void mergesAcrossAPromotedKeysTypeChangeKeepEveryValue() throws Exception {
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            List<String> all = new ArrayList<>();
            for (int b = 0; b < 10; b++) {
                all.addAll(flushBatch(lsm, b, false));
            }
            lsm.mergeAll();
            assertSame("after merging the bigint batches", all, lsm);
            for (int b = 10; b < 15; b++) {
                all.addAll(flushBatch(lsm, b, true));
                assertSame("after flushing string batch " + b, all, lsm);
                lsm.mergeAll();
                assertSame("after merging string batch " + b, all, lsm);
            }
        }
    }

    /** As above, but the bigint batches stay unmerged until the first merge that also holds string values. */
    @Test
    public void aFirstMergeAcrossTheTypeChangeKeepsEveryValue() throws Exception {
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            List<String> all = new ArrayList<>();
            for (int b = 0; b < 12; b++) {
                all.addAll(flushBatch(lsm, b, b >= 10));
            }
            lsm.mergeAll();
            assertSame("after the first merge", all, lsm);
            for (int b = 12; b < 15; b++) {
                all.addAll(flushBatch(lsm, b, true));
                lsm.mergeAll();
                assertSame("after merging string batch " + b, all, lsm);
            }
            assertP40PromotedAsAUnion(lsm);
        }
    }

    /**
     * As a merge policy does: after each flush, once there are {@code run} components, the newest {@code run} are
     * merged, so merges combine a varying mix of bigint-only, string-only and already merged components.
     */
    @Test
    public void partialMergesAcrossTheTypeChangeKeepEveryValue() throws Exception {
        for (int run = 2; run <= 5; run++) {
            try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
                List<String> all = new ArrayList<>();
                for (int b = 0; b < 15; b++) {
                    all.addAll(flushBatch(lsm, b, b >= 10));
                    if (lsm.diskComponents().size() >= run) {
                        lsm.mergeNewest(run);
                        assertSame("run " + run + ", after merging at batch " + b, all, lsm);
                    }
                }
                lsm.mergeAll();
                assertSame("run " + run + ", after the final full merge", all, lsm);
                assertP40PromotedAsAUnion(lsm);
            }
        }
    }

    /**
     * The map's value becomes a union only in a later component, so a merge writes the new arm's column for the older
     * records as one missing level each rather than one per entry. A key promoted later as the new type is then moved
     * out of the map by reading that arm entry by entry, alongside the key column.
     */
    @Test
    public void aKeyPromotedAsANewMapValueTypeMovesOnlyItsOwnValues() throws Exception {
        CollapseSettings.install(CollapseSettings.lowered(16, 1));
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            List<String> all = new ArrayList<>();
            // Too sparse to be promoted: a bigint hot stays in the map.
            all.addAll(flush(lsm, 0, 200, d -> ""));
            all.addAll(flush(lsm, 200, 300, d -> d % 10 == 0 ? ", \"hot\": " + d : ""));
            assertFalse("a sparse hot must stay in the map", promotedAtRoot(lsm, "hot"));
            // A fresh string-valued key in every record: the map's value becomes a union whose string arm is born
            // here, so the merge writes that arm for the records above as one missing level each.
            all.addAll(flush(lsm, 500, 300, d -> ", \"s" + d + "\": \"x" + d + "\""));
            lsm.mergeAll();
            assertSame("after the merge that adds the string arm", all, lsm);
            // A string hot in every record: promoted, as a string, so its moves read the string arm.
            all.addAll(flush(lsm, 800, 300, d -> ", \"hot\": \"s" + d + "\""));
            assertTrue("a dense hot must be promoted", promotedAtRoot(lsm, "hot"));
            lsm.mergeAll();
            assertSame("after the merge that moves the promoted hot", all, lsm);
        }
    }

    /**
     * An input whose map has no value column of the promoted key's type is merged while newer versions replace its
     * last records. Walking the maps of the records before them must leave that column's reader where they end, or
     * skipping the replaced records runs it past its last value.
     */
    @Test
    public void replacedRecordsAfterAMapWithoutThePromotedTypeAreSkipped() throws Exception {
        CollapseSettings.install(CollapseSettings.lowered(16, 1));
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            List<String> all = new ArrayList<>();
            all.addAll(flush(lsm, 0, 200, d -> ""));
            // A sparse bigint hot stays in the map, which holds no string values in this input.
            all.addAll(flush(lsm, 200, 300, d -> d % 10 == 0 ? ", \"hot\": " + d : ""));
            assertFalse("a sparse hot must stay in the map", promotedAtRoot(lsm, "hot"));
            // A string hot in every record, promoted as a string, and newer versions of the input's last records.
            List<String> hot = ColumnLsmHarnessTest.records(800, 300, d -> ", \"hot\": \"s" + d + "\"");
            List<String> replacing = ColumnLsmHarnessTest.records(450, 20, d -> ", \"v\": 2");
            List<String> batch = new ArrayList<>(hot);
            batch.addAll(replacing);
            lsm.insert(batch);
            lsm.flush();
            assertTrue("a dense hot must be promoted", promotedAtRoot(lsm, "hot"));
            for (int i = 0; i < replacing.size(); i++) {
                all.set(450 + i, replacing.get(i));
            }
            all.addAll(hot);
            lsm.mergeAll();
            assertSame("after the merge that skips the replaced records", all, lsm);
        }
    }

    private static List<String> flush(ColumnLsmHarness lsm, int from, int count, IntFunction<String> extra)
            throws Exception {
        List<String> batch = ColumnLsmHarnessTest.records(from, count, extra);
        lsm.insert(batch);
        lsm.flush();
        return batch;
    }

    private static boolean promotedAtRoot(ColumnLsmHarness lsm, String name) throws Exception {
        FlushColumnMetadata schema = lsm.newestSchema();
        return PromotionTest.promoted(schema, schema.getRoot(), name);
    }

    /** The fixture must reach the ticket's shape: items collapsed, p40 promoted out of it, and now a union. */
    private static void assertP40PromotedAsAUnion(ColumnLsmHarness lsm) throws Exception {
        FlushColumnMetadata schema = lsm.newestSchema();
        ObjectSchemaNode items = (ObjectSchemaNode) schema.getRoot().getChild(index(schema, "items"));
        assertTrue("items must be collapsed", items.isCollapsed());
        assertTrue("p40 must be promoted out of items", PromotionTest.promoted(schema, items, "p40"));
        assertTrue("p40 must be a union", items.getChild(index(schema, "p40")) instanceof UnionSchemaNode);
    }

    private static int index(FlushColumnMetadata schema, String name) throws Exception {
        return schema.getFieldNamesDictionary().getFieldNameIndex(PromotionTest.name(name));
    }

    private static List<String> flushBatch(ColumnLsmHarness lsm, int b, boolean p40String) throws Exception {
        List<String> batch = new ArrayList<>(BATCH);
        for (int i = b * BATCH; i < (b + 1) * BATCH; i++) {
            batch.add(order(i, p40String));
        }
        lsm.insert(batch);
        lsm.flush();
        return batch;
    }

    /**
     * An order whose items gain two fresh names each, so items collapses; from order 3000 the dense keys p40, p31,
     * p30, p29 and p20 appear in that percentage of orders, and get promoted.
     */
    static String order(int i, boolean p40String) {
        StringBuilder items = new StringBuilder();
        items.append("\"sku_").append(100000 + i).append("\": ").append(1 + i % 4);
        items.append(", \"sku_").append(200000 + i).append("\": 2");
        if (i % 10 < 4) {
            items.append(", \"sku_HOT\": 9");
        }
        if (i % 10 < 2) {
            items.append(", \"sku_WARM\": 7");
        }
        if (i >= 3000) {
            int pct = i % 100;
            if (pct < 40) {
                items.append(", \"p40\": ").append(p40String ? "\"forty\"" : "1");
            }
            for (int p : new int[] { 31, 30, 29, 20 }) {
                if (pct < p) {
                    items.append(", \"p").append(p).append("\": 1");
                }
            }
        }
        return "{\"id\": " + i + ", \"customer\": \"" + new String[] { "acme", "globex", "initech" }[i % 3]
                + "\", \"total\": " + i % 500 + ", \"items\": {" + items + "}}";
    }

    /** Whole records and a projection of items.p40 both read back as written; failures name every wrong id. */
    private static void assertSame(String when, List<String> expected, ColumnLsmHarness lsm) throws Exception {
        assertSameIds(when + ", whole records", expected, lsm.scan(), null);
        assertSameIds(when + ", items.p40", expected, lsm.scan(ITEMS_P40), "p40");
    }

    private static void assertSameIds(String when, List<String> expected, List<String> actual, String itemsField)
            throws Exception {
        assertEquals(when + ": record count", expected.size(), actual.size());
        List<String> wrong = new ArrayList<>();
        for (int i = 0; i < expected.size(); i++) {
            JsonNode want = MAPPER.readTree(expected.get(i));
            JsonNode got = MAPPER.readTree(actual.get(i));
            if (itemsField != null) {
                want = want.path("items").path(itemsField);
                got = got.path("items").path(itemsField);
            }
            if (!want.equals(got)) {
                wrong.add(i + ": want " + want + " got " + got);
            }
        }
        assertEquals(when + ": " + wrong.size() + " wrong " + (wrong.size() > 20 ? wrong.subList(0, 20) : wrong), 0,
                wrong.size());
    }
}
