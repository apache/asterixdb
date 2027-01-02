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

import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.IAType;
import org.junit.Test;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Deleting every component of an index, as truncating it, clearing it or aborting its first atomic statement does,
 * leaves no value in any column, so the schema the next flush writes holds only the columns of what was ingested since.
 * While a component is left, or one yet to be added has taken the schema, the schema stays, as that component's columns
 * are numbered in it.
 */
public class TruncateSchemaResetTest {
    private static final ARecordType META_TYPE = new ARecordType("MetaType", new String[0], new IAType[0], true);
    private static final int WIDE_FIELDS = 40;
    private static final int RECORDS = 10;

    @Test
    public void recordColumnsStartOverAfterTruncate() throws Exception {
        int narrow = columnsOf(narrowRecords(), null);
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            lsm.insert(wideRecords());
            lsm.flush();
            int wide = lsm.newestSchema().getNumberOfColumns();
            assertTrue("the wide records must add columns: " + wide + " vs " + narrow, wide > narrow);

            lsm.insert(wideRecords());
            lsm.truncate();
            assertTrue(lsm.diskComponents().isEmpty());
            lsm.insert(narrowRecords());
            lsm.flush();
            assertEquals(narrow, lsm.newestSchema().getNumberOfColumns());
            assertEquals(narrow, lsm.schemaStats().getColumns());

            lsm.restart();
            assertEquals(narrowRecords(), lsm.scan());
            lsm.insert(narrowRecords());
            lsm.flush();
            assertEquals(narrow, lsm.newestSchema().getNumberOfColumns());
        }
    }

    @Test
    public void metaColumnsStartOverAfterTruncate() throws Exception {
        int narrow = columnsOf(narrowRecords(), narrowMetas());
        try (ColumnLsmHarness lsm = new ColumnLsmHarness(32 * 1024, META_TYPE)) {
            lsm.insert(narrowRecords(), wideMetas());
            lsm.flush();
            int wide = lsm.newestSchema().getNumberOfColumns();
            assertTrue("the wide meta records must add columns: " + wide + " vs " + narrow, wide > narrow);

            lsm.truncate();
            lsm.insert(narrowRecords(), narrowMetas());
            lsm.flush();
            assertEquals(narrow, lsm.newestSchema().getNumberOfColumns());
        }
    }

    @Test
    public void deletingOnlyTheNewestComponentKeepsTheSchema() throws Exception {
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            lsm.insert(wideRecords());
            lsm.flush();
            int wide = lsm.newestSchema().getNumberOfColumns();
            lsm.insert(narrowRecords());
            lsm.flush();

            lsm.deleteNewest();
            assertEquals(1, lsm.diskComponents().size());
            lsm.insert(narrowRecords());
            lsm.flush();
            assertEquals(wide, lsm.newestSchema().getNumberOfColumns());
            assertEquals(narrowRecords(), lsm.scan());
        }
    }

    @Test
    public void uncommittedComponentKeepsTheSchema() throws Exception {
        try (ColumnLsmHarness lsm = new ColumnLsmHarness(32 * 1024, null, true)) {
            lsm.insert(wideRecords());
            lsm.flush();
            lsm.commit();
            int wide = lsm.newestSchema().getNumberOfColumns();
            lsm.insert(wideRecords());
            lsm.flush();

            // the truncate deletes only the committed component; the uncommitted one joins the index on commit
            lsm.truncate();
            assertTrue(lsm.diskComponents().isEmpty());
            lsm.commit();
            lsm.insert(otherRecords());
            lsm.flush();
            lsm.commit();
            List<String> expected = new ArrayList<>(wideRecords());
            expected.addAll(otherRecords());
            assertJsonEquals(expected, lsm.scan());
            assertTrue(lsm.newestSchema().getNumberOfColumns() > wide);
            lsm.mergeAll();
            assertJsonEquals(expected, lsm.scan());
        }
    }

    @Test
    public void flushDuringTruncateKeepsTheSchema() throws Exception {
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            lsm.insert(wideRecords());
            lsm.flush();
            int wide = lsm.newestSchema().getNumberOfColumns();

            lsm.truncateDuringFlush(wideRecords());
            assertEquals(1, lsm.diskComponents().size());
            lsm.insert(otherRecords());
            lsm.flush();
            List<String> expected = new ArrayList<>(wideRecords());
            expected.addAll(otherRecords());
            assertJsonEquals(expected, lsm.scan());
            assertTrue(lsm.newestSchema().getNumberOfColumns() > wide);
            lsm.mergeAll();
            assertJsonEquals(expected, lsm.scan());
        }
    }

    @Test
    public void columnsStartOverAfterAbort() throws Exception {
        int narrow = columnsOf(narrowRecords(), null);
        try (ColumnLsmHarness lsm = new ColumnLsmHarness(32 * 1024, null, true)) {
            lsm.insert(narrowRecords());
            lsm.flush();
            lsm.insert(wideRecords());
            lsm.flush();
            assertTrue(lsm.schemaStats().getColumns() > narrow);

            lsm.abort();
            lsm.insert(narrowRecords());
            lsm.flush();
            lsm.commit();
            assertEquals(1, lsm.diskComponents().size());
            assertEquals(narrow, lsm.newestSchema().getNumberOfColumns());
            assertEquals(narrow, lsm.schemaStats().getColumns());
            assertEquals(narrowRecords(), lsm.scan());
        }
    }

    @Test
    public void abortKeepsTheSchemaOfCommittedComponents() throws Exception {
        try (ColumnLsmHarness lsm = new ColumnLsmHarness(32 * 1024, null, true)) {
            lsm.insert(wideRecords());
            lsm.flush();
            lsm.commit();
            int wide = lsm.newestSchema().getNumberOfColumns();

            lsm.insert(narrowRecords());
            lsm.flush();
            lsm.abort();
            lsm.insert(otherRecords());
            lsm.flush();
            lsm.commit();
            List<String> expected = new ArrayList<>(wideRecords());
            expected.addAll(otherRecords());
            assertJsonEquals(expected, lsm.scan());
            assertTrue(lsm.newestSchema().getNumberOfColumns() > wide);
        }
    }

    @Test
    public void columnsStartOverAfterClear() throws Exception {
        int narrow = columnsOf(narrowRecords(), null);
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            lsm.insert(wideRecords());
            lsm.flush();
            lsm.insert(wideRecords());

            lsm.clear();
            assertTrue(lsm.diskComponents().isEmpty());
            lsm.insert(narrowRecords());
            lsm.flush();
            assertEquals(narrow, lsm.newestSchema().getNumberOfColumns());
            assertEquals(narrowRecords(), lsm.scan());
        }
    }

    private static void assertJsonEquals(List<String> expected, List<String> actual) throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            assertEquals(mapper.readTree(expected.get(i)), mapper.readTree(actual.get(i)));
        }
    }

    /** Records after {@link #wideRecords()}' keys, of a field they lack, which a schema started over numbers first. */
    private static List<String> otherRecords() {
        List<String> records = new ArrayList<>();
        for (int id = RECORDS; id < 2 * RECORDS; id++) {
            records.add("{\"id\":" + id + ",\"b\":\"" + id + "\"}");
        }
        return records;
    }

    /** The columns of a schema that has seen only {@code records}, with {@code metas} if not null. */
    private static int columnsOf(List<String> records, List<String> metas) throws Exception {
        try (ColumnLsmHarness lsm = new ColumnLsmHarness(32 * 1024, metas == null ? null : META_TYPE)) {
            lsm.insert(records, metas);
            lsm.flush();
            return lsm.newestSchema().getNumberOfColumns();
        }
    }

    private static List<String> wideRecords() {
        List<String> records = new ArrayList<>();
        for (int id = 0; id < RECORDS; id++) {
            StringBuilder record = new StringBuilder("{\"id\": " + id + ", \"a\": " + id);
            for (int f = 0; f < WIDE_FIELDS; f++) {
                record.append(", \"w").append(f).append("\": ").append(f);
            }
            records.add(record.append('}').toString());
        }
        return records;
    }

    private static List<String> narrowRecords() {
        List<String> records = new ArrayList<>();
        for (int id = 0; id < RECORDS; id++) {
            records.add("{\"id\":" + id + ",\"a\":" + id + "}");
        }
        return records;
    }

    private static List<String> wideMetas() {
        List<String> metas = new ArrayList<>();
        for (int id = 0; id < RECORDS; id++) {
            StringBuilder xattrs = new StringBuilder();
            for (int f = 0; f < WIDE_FIELDS; f++) {
                xattrs.append(f == 0 ? "" : ", ").append("\"x").append(f).append("\": ").append(f);
            }
            metas.add("{\"cas\": " + id + ", \"xattrs\": {" + xattrs + "}}");
        }
        return metas;
    }

    private static List<String> narrowMetas() {
        List<String> metas = new ArrayList<>();
        for (int id = 0; id < RECORDS; id++) {
            metas.add("{\"cas\": " + id + "}");
        }
        return metas;
    }
}
