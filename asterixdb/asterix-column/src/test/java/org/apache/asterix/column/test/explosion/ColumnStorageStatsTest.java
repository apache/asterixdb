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
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.apache.asterix.column.filter.FalseColumnFilterEvaluator;
import org.apache.asterix.column.filter.NoOpColumnFilterEvaluatorFactory;
import org.apache.asterix.column.filter.iterable.IColumnIterableFilterEvaluatorFactory;
import org.apache.asterix.column.filter.range.IColumnRangeFilterEvaluatorFactory;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.IAType;
import org.apache.hyracks.storage.am.lsm.btree.column.stats.ColumnStorageStats;
import org.apache.hyracks.storage.am.lsm.btree.column.stats.ColumnStorageStats.LeafOutcome;
import org.apache.hyracks.storage.am.lsm.btree.column.utils.ColumnUtil;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIOOperation.LSMIOOperationType;
import org.junit.Test;

/**
 * What {@link ColumnStorageStats} counts through real flushes, a merge and queries: the rows each operation turns into
 * columns, what queries do with each mega-leaf node, and the pages a projection leaves unread. The totals are shared
 * by every test in the JVM, so only their growth is checked.
 */
public class ColumnStorageStatsTest {
    private static final ARecordType ID_ONLY =
            new ARecordType("ID", new String[] { "id" }, new IAType[] { BuiltinType.ANY }, true);
    private static final IColumnRangeFilterEvaluatorFactory NO_MIN_MAX_MATCH = accessors -> () -> false;
    private static final IColumnIterableFilterEvaluatorFactory NO_VALUE_MATCH =
            context -> FalseColumnFilterEvaluator.INSTANCE;

    @Test
    public void flushesAndMergesCountTheRowsTheyTransform() throws Exception {
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            Transform flushBefore = Transform.of(LSMIOOperationType.FLUSH);
            lsm.insert(records(0, 300));
            lsm.flush();
            lsm.insert(records(300, 200));
            lsm.flush();
            Transform flushed = Transform.of(LSMIOOperationType.FLUSH).minus(flushBefore);
            assertEquals("every row flushed", 500, flushed.tuples);
            assertTrue("flushing took time", flushed.nanos > 0);

            Transform mergeBefore = Transform.of(LSMIOOperationType.MERGE);
            lsm.mergeAll();
            Transform merged = Transform.of(LSMIOOperationType.MERGE).minus(mergeBefore);
            assertEquals("every row merged", 500, merged.tuples);
            assertTrue("merging took time", merged.nanos > 0);
        }
    }

    /** A merge reads every column of every leaf, which is not a query's reading, so it counts no reads. */
    @Test
    public void queriesCountWhatTheyDoWithEachLeaf() throws Exception {
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            lsm.insert(records(0, 2000));
            lsm.flush();
            lsm.insert(records(2000, 2000));
            lsm.flush();
            Reads before = Reads.now();
            lsm.mergeAll();
            assertEquals("a merge is not a query", before, Reads.now());

            assertEquals(4000, lsm.scan().size());
            Reads whole = Reads.now().minus(before);
            assertTrue("the scan read leaves", whole.read > 0);
            assertEquals(0, whole.skippedMinMax + whole.skippedValue);
            assertTrue("each leaf read whole spans pages", whole.pagesRead > whole.read);

            before = Reads.now();
            assertEquals(4000, lsm.scan(ID_ONLY).size());
            Reads keysOnly = Reads.now().minus(before);
            assertEquals("the same leaves", whole.read, keysOnly.read);
            assertEquals("only page zero, which holds the key", keysOnly.read, keysOnly.pagesRead);
            assertEquals("the rest of each leaf is skipped", whole.pagesRead + whole.pagesSkipped - keysOnly.pagesRead,
                    keysOnly.pagesSkipped);

            // A skipped leaf still yields its keys, which reconcile the components; the query's own filter drops them
            before = Reads.now();
            lsm.scan(ID_ONLY, NO_MIN_MAX_MATCH, NoOpColumnFilterEvaluatorFactory.INSTANCE);
            Reads minMax = Reads.now().minus(before);
            assertEquals(new Reads(0, whole.read, 0, 0, 0), minMax);

            before = Reads.now();
            lsm.scan(ID_ONLY, NoOpColumnFilterEvaluatorFactory.INSTANCE, NO_VALUE_MATCH);
            Reads values = Reads.now().minus(before);
            assertEquals(new Reads(0, 0, whole.read, 0, 0), values);
        }
    }

    @Test
    public void anIndexRecordsTheSizeOfTheSchemaItStores() throws Exception {
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            lsm.insert(records(0, 100));
            lsm.flush();
            int stored = ColumnUtil.getColumnMetadataCopy(lsm.diskComponents().get(0).getMetadata()).getLength();
            assertEquals(stored, lsm.schemaStats().getSchemaBytes());
            lsm.restart();
            assertEquals("as loaded", stored, lsm.schemaStats().getSchemaBytes());
        }
    }

    /** Document {@code d}: its id and three long strings, so that a leaf read whole spans several pages. */
    private static List<String> records(int from, int count) {
        String text = "x".repeat(400);
        List<String> lines = new ArrayList<>();
        for (int d = from; d < from + count; d++) {
            lines.add("{\"id\": " + d + ", \"a\": \"a" + d + text + "\", \"b\": \"b" + d + text + "\", \"c\": \"c" + d
                    + text + "\"}");
        }
        return lines;
    }

    private record Transform(long tuples, long nanos) {
        static Transform of(LSMIOOperationType operation) {
            return new Transform(ColumnStorageStats.getTransformTuples(operation),
                    ColumnStorageStats.getTransformNanos(operation));
        }

        Transform minus(Transform earlier) {
            return new Transform(tuples - earlier.tuples, nanos - earlier.nanos);
        }
    }

    private record Reads(long read, long skippedMinMax, long skippedValue, long pagesRead, long pagesSkipped) {
        static Reads now() {
            return new Reads(ColumnStorageStats.getLeaves(LeafOutcome.READ),
                    ColumnStorageStats.getLeaves(LeafOutcome.SKIPPED_MIN_MAX),
                    ColumnStorageStats.getLeaves(LeafOutcome.SKIPPED_VALUE_FILTER), ColumnStorageStats.getPagesRead(),
                    ColumnStorageStats.getPagesSkipped());
        }

        Reads minus(Reads earlier) {
            return new Reads(read - earlier.read, skippedMinMax - earlier.skippedMinMax,
                    skippedValue - earlier.skippedValue, pagesRead - earlier.pagesRead,
                    pagesSkipped - earlier.pagesSkipped);
        }
    }
}
