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
import java.util.List;

import org.apache.asterix.om.types.AOrderedListType;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.IAType;
import org.apache.hyracks.data.std.api.IValueReference;
import org.junit.Test;

/**
 * A projected path through a null object reads null, as a row does: {@code a.b.c} of {@code {"a": {"b": null}}} is
 * null, whatever columns the component has under {@code b}, and whether or not a newer component, or a merge with one,
 * has added the requested column. So does an index into a null: {@code a[0]} of {@code {"a": null}} is null, even
 * where the component holds no array for {@code a}.
 */
public class NullAncestorProjectionTest {
    private static final ARecordType B_C =
            new ARecordType("b", new String[] { "c" }, new IAType[] { BuiltinType.ANY }, true);
    private static final ARecordType A_B_C = new ARecordType("a", new String[] { "b" }, new IAType[] { B_C }, true);
    private static final ARecordType ROOT =
            new ARecordType("ALL", new String[] { "id", "a" }, new IAType[] { BuiltinType.ANY, A_B_C }, true);
    /** {@code a.x} */
    private static final ARecordType A_X =
            new ARecordType("ALL", new String[] { "id", "a" }, new IAType[] { BuiltinType.ANY,
                    new ARecordType("a", new String[] { "x" }, new IAType[] { BuiltinType.ANY }, true) }, true);
    /** {@code a.y} */
    private static final ARecordType A_Y =
            new ARecordType("ALL", new String[] { "id", "a" }, new IAType[] { BuiltinType.ANY,
                    new ARecordType("a", new String[] { "y" }, new IAType[] { BuiltinType.ANY }, true) }, true);
    /** {@code a[0]} */
    private static final ARecordType A_ITEM = new ARecordType("ALL", new String[] { "id", "a" },
            new IAType[] { BuiltinType.ANY, new AOrderedListType(BuiltinType.ANY, "a") }, true);
    /** {@code a[*].x} */
    private static final ARecordType A_ITEM_X = new ARecordType("ALL", new String[] { "id", "a" },
            new IAType[] { BuiltinType.ANY,
                    new AOrderedListType(
                            new ARecordType("item", new String[] { "x" }, new IAType[] { BuiltinType.ANY }, true),
                            "a") },
            true);

    @Test
    public void aNullObjectAloneInItsComponent() throws Exception {
        assertProjected(List.of("{\"id\": 15, \"a\": {\"b\": null}}"), "{\"id\":15,\"a\":{\"b\":null}}");
    }

    @Test
    public void aNullObjectBesideEmptyOnes() throws Exception {
        assertProjected(
                List.of("{\"id\": 2, \"a\": {}}", "{\"id\": 4, \"a\": {\"b\": {}}}",
                        "{\"id\": 15, \"a\": {\"b\": null}}"),
                "{\"id\":2,\"a\":{}}", "{\"id\":4,\"a\":{\"b\":{}}}", "{\"id\":15,\"a\":{\"b\":null}}");
    }

    @Test
    public void aNullObjectBesideOnesThatHaveTheField() throws Exception {
        assertProjected(
                List.of("{\"id\": 2, \"a\": {}}", "{\"id\": 4, \"a\": {\"b\": {}}}",
                        "{\"id\": 5, \"a\": {\"b\": {\"c\": null}}}", "{\"id\": 15, \"a\": {\"b\": null}}"),
                "{\"id\":2,\"a\":{}}", "{\"id\":4,\"a\":{\"b\":{}}}", "{\"id\":5,\"a\":{\"b\":{\"c\":null}}}",
                "{\"id\":15,\"a\":{\"b\":null}}");
    }

    @Test
    public void aNullObjectInAComponentOlderThanTheField() throws Exception {
        assertAcrossComponents(A_X,
                List.of(List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": {\"b\": 1}}"),
                        List.of("{\"id\": 3, \"a\": {\"x\": 5}}", "{\"id\": 4, \"a\": null}")),
                "{\"id\":1,\"a\":null}", "{\"id\":2,\"a\":{}}", "{\"id\":3,\"a\":{\"x\":5}}", "{\"id\":4,\"a\":null}");
    }

    @Test
    public void aNullObjectAfterAnObjectInAComponentOlderThanTheField() throws Exception {
        assertAcrossComponents(A_X,
                List.of(List.of("{\"id\": 1, \"a\": {\"b\": 1}}", "{\"id\": 2, \"a\": null}"),
                        List.of("{\"id\": 3, \"a\": {\"x\": 5}}")),
                "{\"id\":1,\"a\":{}}", "{\"id\":2,\"a\":null}", "{\"id\":3,\"a\":{\"x\":5}}");
    }

    @Test
    public void aNullFirstFieldInAComponentOlderThanTheFieldKeepsItsObject() throws Exception {
        // The first column reads null for both, but a null b sits below a: a is an object there
        assertAcrossComponents(A_X,
                List.of(List.of("{\"id\": 1, \"a\": {\"b\": null}}", "{\"id\": 2, \"a\": null}"),
                        List.of("{\"id\": 3, \"a\": {\"b\": 1, \"x\": 5}}")),
                "{\"id\":1,\"a\":{}}", "{\"id\":2,\"a\":null}", "{\"id\":3,\"a\":{\"x\":5}}");
    }

    @Test
    public void aDeeperNullObjectInAComponentOlderThanTheField() throws Exception {
        assertAcrossComponents(ROOT,
                List.of(List.of("{\"id\": 1, \"a\": {\"b\": null}}", "{\"id\": 2, \"a\": {\"b\": {\"d\": 1}}}"),
                        List.of("{\"id\": 3, \"a\": {\"b\": {\"c\": 5}}}")),
                "{\"id\":1,\"a\":{\"b\":null}}", "{\"id\":2,\"a\":{\"b\":{}}}", "{\"id\":3,\"a\":{\"b\":{\"c\":5}}}");
    }

    @Test
    public void aNullOnlyFieldThatLaterBecameAnObject() throws Exception {
        // a's null column is reused by the object's first column, which so carries the older component's null
        assertAcrossComponents(A_Y,
                List.of(List.of("{\"id\": 1, \"a\": null}"), List.of("{\"id\": 2, \"a\": {\"x\": 5}}"),
                        List.of("{\"id\": 3, \"a\": {\"y\": 6}}")),
                "{\"id\":1,\"a\":null}", "{\"id\":2,\"a\":{}}", "{\"id\":3,\"a\":{\"y\":6}}");
    }

    @Test
    public void aFirstColumnNotAskedForIsReadButLeftOutOfTheRecord() throws Exception {
        // Left in, it widens every item of an array the query unnests
        ARecordType itemX = new ARecordType("ALL", new String[] { "arr" },
                new IAType[] { new AOrderedListType(
                        new ARecordType("item", new String[] { "x" }, new IAType[] { BuiltinType.ANY }, true), "arr") },
                true);
        ColumnFlushHarness harness = new ColumnFlushHarness();
        ColumnFlushHarness.Component component = harness
                .writeComponent(List.of("{\"arr\": [{\"b\": 1, \"x\": 5}, null, {\"b\": 2, \"x\": 6}, {\"b\": 3}]}"));
        ColumnFlushHarness.Component xOnly =
                harness.writeComponent(List.of("{\"arr\": [{\"x\": 5}, null, {\"x\": 6}, {}]}"));
        IValueReference record = harness.assembleProjected(component, itemX, null).get(0);
        assertEquals("{\"arr\":[{\"x\":5},null,{\"x\":6},{}]}",
                ColumnFlushHarness.jsonMarkingMissing(record).replace(" ", ""));
        assertEquals(harness.assembleProjected(xOnly, itemX, null).get(0).getLength(), record.getLength());
        assertEquals("b must still be read, for its nulls", ColumnFlushHarness.projectedColumns(xOnly, itemX, null) + 1,
                ColumnFlushHarness.projectedColumns(component, itemX, null));
    }

    @Test
    public void aMissingObjectInAComponentOlderThanTheFieldStaysMissing() throws Exception {
        assertAcrossComponents(A_X,
                List.of(List.of("{\"id\": 1}", "{\"id\": 2, \"a\": {\"b\": 1}}"),
                        List.of("{\"id\": 3, \"a\": {\"x\": 5}}")),
                "{\"id\":1}", "{\"id\":2,\"a\":{}}", "{\"id\":3,\"a\":{\"x\":5}}");
    }

    @Test
    public void aScalarUnionAskedForAsAnObjectKeepsEveryType() throws Exception {
        // A type check pushed down with x.b, such as get_type(x), sees the projected x: it must not lose its strings
        IAType xB = new ARecordType("x", new String[] { "b" }, new IAType[] { BuiltinType.ANY }, true);
        ARecordType topLevel =
                new ARecordType("ALL", new String[] { "id", "x" }, new IAType[] { BuiltinType.ANY, xB }, true);
        ARecordType nested = new ARecordType("ALL", new String[] { "id", "a" },
                new IAType[] { BuiltinType.ANY, new ARecordType("a", new String[] { "x" }, new IAType[] { xB }, true) },
                true);
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            lsm.insert(List.of("{\"id\": 1, \"x\": 1, \"a\": {\"x\": 1}}",
                    "{\"id\": 2, \"x\": \"s\", \"a\": {\"x\": \"s\"}}"));
            lsm.flush();
            assertEquals(List.of("{\"id\":1,\"x\":1}", "{\"id\":2,\"x\":\"s\"}"), scan(lsm, topLevel));
            assertEquals(List.of("{\"id\":1,\"a\":{\"x\":1}}", "{\"id\":2,\"a\":{\"x\":\"s\"}}"), scan(lsm, nested));
        }
    }

    @Test
    public void anIndexIntoANullThatIsNeverAnArray() throws Exception {
        List<String> records = List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": null}");
        assertScanned(A_ITEM, records, "{\"id\":1,\"a\":null}", "{\"id\":2,\"a\":null}");
        assertScanned(A_ITEM_X, records, "{\"id\":1,\"a\":null}", "{\"id\":2,\"a\":null}");
    }

    @Test
    public void anIndexIntoANullBesideAnObject() throws Exception {
        assertScanned(A_ITEM, List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": {\"b\": 1}}"),
                "{\"id\":1,\"a\":null}", "{\"id\":2,\"a\":{}}");
    }

    @Test
    public void anIndexIntoANullKeptInAUnionsOriginalType() throws Exception {
        // a starts as an object, so its nulls are written there, not in the array the union gains next
        assertScanned(A_ITEM,
                List.of("{\"id\": 1, \"a\": {\"b\": 1}}", "{\"id\": 2, \"a\": [1]}", "{\"id\": 3, \"a\": null}"),
                "{\"id\":1,\"a\":{}}", "{\"id\":2,\"a\":[1]}", "{\"id\":3,\"a\":null}");
    }

    @Test
    public void anIndexIntoAMissingValueStaysMissing() throws Exception {
        assertScanned(A_ITEM, List.of("{\"id\": 1}", "{\"id\": 2, \"a\": null}"), "{\"id\":1}",
                "{\"id\":2,\"a\":null}");
    }

    private static void assertProjected(List<String> records, String... expected) throws Exception {
        ColumnFlushHarness harness = new ColumnFlushHarness();
        ColumnFlushHarness.Component component = harness.writeComponent(records);
        List<String> actual = new ArrayList<>();
        for (IValueReference record : harness.assembleProjected(component, ROOT, null)) {
            actual.add(ColumnFlushHarness.json(record).replace(" ", ""));
        }
        assertEquals(List.of(expected), actual);
    }

    /**
     * Flushes each batch of {@code components} to its own component, then reads them all through a projection of
     * {@code requested}, before and after merging them into one.
     */
    private static void assertAcrossComponents(ARecordType requested, List<List<String>> components, String... expected)
            throws Exception {
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            for (List<String> records : components) {
                lsm.insert(records);
                lsm.flush();
            }
            assertEquals("before merge", List.of(expected), scan(lsm, requested));
            lsm.mergeAll();
            assertEquals("after merge", List.of(expected), scan(lsm, requested));
        }
    }

    private static List<String> scan(ColumnLsmHarness lsm, ARecordType requested) throws Exception {
        List<String> actual = new ArrayList<>();
        for (String record : lsm.scan(requested)) {
            actual.add(record.replace(" ", ""));
        }
        return actual;
    }

    /** Writes {@code records} to one flushed component and reads them through the LSM index's projection. */
    private static void assertScanned(ARecordType requested, List<String> records, String... expected)
            throws Exception {
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            lsm.insert(records);
            lsm.flush();
            List<String> actual = new ArrayList<>();
            for (String record : lsm.scanMarkingMissing(requested)) {
                actual.add(record.replace(" ", ""));
            }
            assertEquals(List.of(expected), actual);
        }
    }
}
