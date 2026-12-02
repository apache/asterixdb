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

import org.apache.asterix.column.common.row.DummyLSMBTreeTupleReference;
import org.apache.asterix.column.metadata.schema.AbstractSchemaNode;
import org.apache.asterix.column.metadata.schema.CollapseTrigger;
import org.apache.asterix.column.metadata.schema.ObjectSchemaNode;
import org.apache.asterix.column.metadata.schema.UnionSchemaNode;
import org.apache.asterix.column.metadata.schema.collection.AbstractCollectionSchemaNode;
import org.apache.asterix.column.operation.lsm.flush.FlushColumnMetadata;
import org.apache.asterix.column.operation.lsm.flush.FlushColumnTupleWriter;
import org.apache.asterix.om.types.AOrderedListType;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.AUnionType;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.IAType;
import org.apache.hyracks.data.std.api.IValueReference;
import org.apache.hyracks.storage.am.lsm.btree.column.cloud.buffercache.write.DefaultColumnWriteContext;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * A flush collapses an object once one tuple has minted the wide-window bound of new names in it (1,024 by default),
 * and sizes the tuple beforehand assuming exactly that. The bound is one tuple's, so its count must start afresh with
 * each tuple, in every flush; and the sizing must count every column the collapse makes the flush write.
 */
public class WideDocumentBoundTest {
    /** The default bound: windowMaxNewNames x growingWindowsLimit. */
    private static final int BOUND = 1024;

    @Before
    public void configure() {
        CollapseSettings.install();
    }

    @After
    public void restore() {
        CollapseSettings.reset();
    }

    /**
     * The schema outlives a flush, while each flush numbers its tuples from one. A count keyed on that number would
     * carry over to the next flush's first tuple, and collapse an object whose names no one document ever minted: here
     * 600 and then 500, each under the bound, but 1,100 together.
     */
    @Test
    public void namesMintedByTuplesOfDifferentFlushesAreNotAddedUp() throws Exception {
        try (ColumnLsmHarness lsm = new ColumnLsmHarness(128 * 1024)) {
            List<String> docs = new ArrayList<>();
            int from = 0;
            for (int names : new int[] { 600, 500 }) {
                String doc = keys(docs.size() + 1, from, names);
                docs.add(doc);
                from += names;
                lsm.insert(List.of(doc));
                lsm.flush();
            }
            assertEquals("no document minted " + BOUND + " names", 0,
                    lsm.schemaStats().getCollapses(CollapseTrigger.WIDE_WINDOW));
            assertFalse(childObject(lsm.newestSchema(), "m").isCollapsed());
            ColumnLsmHarnessTest.assertSameRecords(docs, lsm.scan());
        }
    }

    /**
     * An array item mints the bound's names and the next holds only a known one: the second visit collapses the items'
     * node, routes nothing to it and builds its map entry-less.
     */
    @Test
    public void aCollapseThatRoutesNoNameIsSizedForItsEmptyMap() throws Exception {
        assertSizedForEveryColumnWritten(true,
                "{\"id\": 1, \"a\": [{" + fields(0, BOUND) + "}, {" + fields(0, 1) + "}]}");
    }

    /** An item of exactly the bound's names, and no item after it: the detector's own wide window collapses it. */
    @Test
    public void anItemOfExactlyTheBoundsNamesIsSizedForItsEmptyMap() throws Exception {
        assertSizedForEveryColumnWritten(true, "{\"id\": 1, \"a\": [{" + fields(0, BOUND) + "}]}");
    }

    /**
     * As above, then a later item routes a new name of a new type to the map. The map's item is then a union of the
     * missing the empty map holds and the bigint, a column more than a map built by that name alone.
     */
    @Test
    public void aNameRoutedAfterAnEmptyMapIsSizedForTheMapsUnion() throws Exception {
        assertSizedForEveryColumnWritten(true,
                "{\"id\": 1, \"a\": [{" + fields(0, BOUND) + "}, {" + fields(0, 1) + "}, {\"z\": 7}]}");
    }

    /**
     * The bound is reached over several items, the detector's windows closing in between, and the last item holds only
     * a missing field: its declared optional x, absent. The flush writes no MISSING field and checks the bound only
     * before fields it writes, or once a visit's fields are done; the sizing must collapse at the same points, or it
     * sizes a map the flush has not built, and has its schema copy taken anew for the next tuple for nothing.
     */
    @Test
    public void aMissingFieldAfterTheBoundIsSizedExactlyAsWritten() throws Exception {
        StringBuilder sb = new StringBuilder("{\"id\": 1, \"a\": [{\"x\": 0}, {").append(fields(0, 1000)).append('}');
        for (int q = 0; q < 70; q++) {
            sb.append(", {\"x\": ").append(q).append('}');
        }
        sb.append(", {").append(fields(1000, BOUND - 1000)).append("}, {}]}");
        ARecordType item = new ARecordType("Item", new String[] { "x" },
                new IAType[] { AUnionType.createUnknownableType(BuiltinType.AINT64) }, true);
        ARecordType type = new ARecordType("Doc", new String[] { "id", "a" },
                new IAType[] { BuiltinType.AINT64, new AOrderedListType(item, null) }, true);

        ColumnFlushHarness harness = new ColumnFlushHarness();
        FlushColumnMetadata md = harness.freshMetadata(harness.createFile(), type);
        FlushColumnTupleWriter writer = new FlushColumnTupleWriter(md, ColumnFlushHarness.PAGE_SIZE, 1000, 0.15,
                512 * 1024, DefaultColumnWriteContext.INSTANCE);
        DummyLSMBTreeTupleReference tuple = new DummyLSMBTreeTupleReference();
        try {
            tuple.set(ColumnFlushHarness.parse(List.of(sb.toString()), type).get(0));
            writer.updateColumnMetadataForCurrentTuple(tuple);
            writer.writeTuple(tuple);
            assertTrue("the items' node must collapse", anyCollapsed(md.getRoot()));
            assertEquals("sized as written", writer.getAbsoluteNumberOfColumns(false),
                    writer.getAbsoluteNumberOfColumns(true));
        } finally {
            writer.close();
        }
    }

    /**
     * With collapse off the bound does not apply, and nothing collapses; the sizing still counts every column, which
     * is every name.
     */
    @Test
    public void withCollapseOffEveryNameIsAColumnInBothPasses() throws Exception {
        CollapseSettings.reset();
        assertSizedForEveryColumnWritten(false,
                "{\"id\": 1, \"a\": [{" + fields(0, BOUND) + "}, {" + fields(0, 1) + "}, {\"z\": 7}]}");
    }

    /**
     * Sizes then writes each document in one flush, and checks after each that the sizing pass counted at least the
     * columns the flush wrote: a count below them lets a tuple into a leaf whose page zero it overflows.
     */
    private static void assertSizedForEveryColumnWritten(boolean collapses, String... docs) throws Exception {
        ColumnFlushHarness harness = new ColumnFlushHarness();
        FlushColumnMetadata md = harness.freshMetadata(harness.createFile());
        FlushColumnTupleWriter writer = new FlushColumnTupleWriter(md, ColumnFlushHarness.PAGE_SIZE, 1000, 0.15,
                512 * 1024, DefaultColumnWriteContext.INSTANCE);
        DummyLSMBTreeTupleReference tuple = new DummyLSMBTreeTupleReference();
        try {
            for (IValueReference record : ColumnFlushHarness.parse(List.of(docs))) {
                tuple.set(record);
                writer.updateColumnMetadataForCurrentTuple(tuple);
                writer.writeTuple(tuple);
                int sized = writer.getAbsoluteNumberOfColumns(true);
                int written = writer.getAbsoluteNumberOfColumns(false);
                assertTrue("sized " + sized + " columns, wrote " + written, sized >= written);
            }
            assertEquals("collapsed", collapses, anyCollapsed(md.getRoot()));
        } finally {
            writer.close();
        }
    }

    private static boolean anyCollapsed(AbstractSchemaNode node) {
        if (node instanceof ObjectSchemaNode object) {
            if (object.isCollapsed()) {
                return true;
            }
            for (AbstractSchemaNode child : object.getChildren()) {
                if (anyCollapsed(child)) {
                    return true;
                }
            }
        } else if (node instanceof AbstractCollectionSchemaNode collection) {
            return collection.getItemNode() != null && anyCollapsed(collection.getItemNode());
        } else if (node instanceof UnionSchemaNode union) {
            for (AbstractSchemaNode child : union.getChildren().values()) {
                if (anyCollapsed(child)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static ObjectSchemaNode childObject(FlushColumnMetadata md, String name) throws Exception {
        return (ObjectSchemaNode) md.getRoot()
                .getChild(md.getFieldNamesDictionary().getFieldNameIndex(PromotionTest.name(name)));
    }

    /** {@code {"id": <id>, "m": {k<from>..k<from+count-1>}}}. */
    private static String keys(int id, int from, int count) {
        return "{\"id\": " + id + ", \"m\": {" + fields(from, count) + "}}";
    }

    private static String fields(int from, int count) {
        StringBuilder sb = new StringBuilder();
        for (int k = from; k < from + count; k++) {
            sb.append(k == from ? "" : ", ").append("\"k").append(k).append("\": ").append(k);
        }
        return sb.toString();
    }
}
