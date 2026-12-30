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
import java.util.Comparator;
import java.util.List;

import org.apache.asterix.om.types.AOrderedListType;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.AbstractCollectionType;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.IAType;
import org.apache.hyracks.data.std.api.IValueReference;
import org.junit.After;
import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;

/**
 * A projection through a null object reads null when the null sits on a page written before a requested column
 * existed, in an older component or earlier in the same flush, and after that component is merged with a newer one:
 * shapes of the object's history that its first column has to survive. Each case is judged by row semantics of the
 * documents written, and may return no field it was not asked for, as that column is read only for its nulls. Records
 * are read with missing values marked, so an array item read as missing does not pass for a null one.
 */
public class NullAncestorAcrossComponentsTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final IAType ANY = BuiltinType.ANY;

    @After
    public void resetCollapse() {
        CollapseSettings.reset();
    }

    @Test
    public void firstChildThatBecameAUnion() throws Exception {
        check(root("a", rec("a", "x", ANY)),
                List.of(List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": {\"b\": 1}}"),
                        List.of("{\"id\": 3, \"a\": {\"b\": \"s\", \"x\": 5}}")));
    }

    @Test
    public void objectThatBecameAUnion() throws Exception {
        check(root("a", rec("a", "x", ANY)), List.of(
                List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": {\"b\": 1}}"),
                List.of("{\"id\": 3, \"a\": 5}", "{\"id\": 4, \"a\": {\"x\": 5}}", "{\"id\": 5, \"a\": null}")));
    }

    @Test
    public void scalarThatBecameAnObject() throws Exception {
        check(root("a", rec("a", "x", ANY)), List.of(List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": 7}"),
                List.of("{\"id\": 3, \"a\": {\"b\": 1}}"), List.of("{\"id\": 4, \"a\": {\"x\": 5}}")));
    }

    @Test
    public void nullThenScalarThenObject() throws Exception {
        check(root("a", rec("a", "y", ANY)),
                List.of(List.of("{\"id\": 1, \"a\": null}"), List.of("{\"id\": 2, \"a\": 5}"),
                        List.of("{\"id\": 3, \"a\": {\"x\": 1}}"), List.of("{\"id\": 4, \"a\": {\"y\": 1}}")));
    }

    @Test
    public void emptyObjectFirst() throws Exception {
        check(root("a", rec("a", "y", ANY)), List.of(List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": {}}"),
                List.of("{\"id\": 3, \"a\": {\"x\": 5}}"), List.of("{\"id\": 4, \"a\": {\"y\": 6}}")));
    }

    @Test
    public void firstChildAskedForAsATypeItNeverHad() throws Exception {
        // a.b is asked for as an array (a.b[*].c), but was only ever an object
        check(root("a", rec("a", "b", arr(rec("bi", "c", ANY)), "x", ANY)),
                List.of(List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": {\"b\": {\"c\": 1}}}"),
                        List.of("{\"id\": 3, \"a\": {\"x\": 5}}")));
    }

    @Test
    public void firstChildThatStartedAsAnEmptyArray() throws Exception {
        check(root("a", rec("a", "x", ANY)),
                List.of(List.of("{\"id\": 1, \"a\": {\"e\": []}}", "{\"id\": 2, \"a\": null}"),
                        List.of("{\"id\": 3, \"a\": {\"e\": [1], \"x\": 5}}")));
    }

    @Test
    public void firstChildThatIsAnArrayOfObjects() throws Exception {
        check(root("a", rec("a", "x", ANY)),
                List.of(List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": {\"l\": [{\"p\": 1}, {\"p\": 2}]}}",
                        "{\"id\": 5, \"a\": {\"l\": []}}"),
                        List.of("{\"id\": 3, \"a\": {\"l\": [{\"p\": 3}], \"x\": 5}}", "{\"id\": 4, \"a\": null}")));
    }

    @Test
    public void arrayItems() throws Exception {
        check(root("arr", arr(rec("item", "x", ANY))),
                List.of(List.of("{\"id\": 1, \"arr\": [{\"b\": 1}, null, {\"b\": 2}]}", "{\"id\": 2, \"arr\": null}",
                        "{\"id\": 5, \"arr\": [null]}", "{\"id\": 6, \"arr\": []}"),
                        List.of("{\"id\": 3, \"arr\": [{\"x\": 5}, null]}")));
    }

    @Test
    public void arrayItemsWhoseFirstChildIsAnArray() throws Exception {
        check(root("arr", arr(rec("item", "x", ANY))),
                List.of(List.of("{\"id\": 1, \"arr\": [{\"l\": [1, 2, 3]}, null, {\"l\": []}, {\"l\": null}]}",
                        "{\"id\": 2, \"arr\": [{\"l\": [[1], 2]}]}", "{\"id\": 4, \"arr\": null}"),
                        List.of("{\"id\": 3, \"arr\": [{\"l\": [1], \"x\": 5}, null, {\"x\": 6}]}")));
    }

    @Test
    public void arrayInsideANullObject() throws Exception {
        check(root("a", rec("a", "arr", arr(rec("item", "x", ANY)))),
                List.of(List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": {\"b\": 1, \"arr\": [{\"p\": 1}]}}"),
                        List.of("{\"id\": 3, \"a\": {\"arr\": [{\"p\": 1, \"x\": 2}, null]}}")));
    }

    @Test
    public void nestedArraysOfObjects() throws Exception {
        check(root("arr", arr(rec("o", "in", arr(rec("i", "x", ANY))))),
                List.of(List.of("{\"id\": 1, \"arr\": [{\"in\": [{\"b\": 1}, null]}, null, {\"in\": null}]}"),
                        List.of("{\"id\": 3, \"arr\": [{\"in\": [{\"x\": 5}]}]}")));
    }

    @Test
    public void objectCollapsedAfterTheNull() throws Exception {
        CollapseSettings.install(CollapseSettings.lowered(8, 1));
        List<String> collapsing = new ArrayList<>();
        for (int d = 10; d < 90; d++) {
            collapsing.add("{\"id\": " + d + ", \"a\": {\"k" + d + "\": " + d + ", \"k" + (d + 1000) + "\": 1}}");
        }
        collapsing.add("{\"id\": 95, \"a\": null}");
        check(root("a", rec("a", "k50", ANY)),
                List.of(List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": {\"b\": 1}}"), collapsing));
    }

    @Test
    public void objectCollapsedFromTheStartWithAKeyPromotedLater() throws Exception {
        CollapseSettings.install(CollapseSettings.lowered(8, 1));
        List<String> first = new ArrayList<>();
        first.add("{\"id\": 1, \"a\": null}");
        for (int d = 10; d < 90; d++) {
            first.add("{\"id\": " + d + ", \"a\": {\"k" + d + "\": " + d + "}}");
        }
        List<String> second = new ArrayList<>();
        for (int d = 100; d < 190; d++) {
            second.add("{\"id\": " + d + ", \"a\": {\"k" + d + "\": " + d + ", \"hot\": " + d + "}}");
        }
        check(root("a", rec("a", "hot", ANY)), List.of(first, second));
    }

    @Test
    public void firstChildThatBecameAnArrayReadAsOne() throws Exception {
        for (String older : List.of("{\"c\": 1}", "1")) {
            check(root("a", rec("a", "b", arr(rec("bi", "c", ANY)))),
                    List.of(List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": {\"b\": " + older + "}}"),
                            List.of("{\"id\": 3, \"a\": {\"b\": [{\"c\": 1}]}}")));
        }
    }

    @Test
    public void firstChildThatBecameAnArrayReadAsOneBesideAnotherField() throws Exception {
        check(root("a", rec("a", "b", arr(ANY), "x", ANY)),
                List.of(List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": {\"b\": {\"p\": 1}}}"),
                        List.of("{\"id\": 3, \"a\": {\"b\": [1, 2], \"x\": 5}}")));
    }

    @Test
    public void topLevelObjectThatBecameAnArrayReadAsOne() throws Exception {
        check(root("arr", arr(ANY)), List.of(List.of("{\"id\": 1, \"arr\": null}", "{\"id\": 2, \"arr\": {\"p\": 1}}"),
                List.of("{\"id\": 3, \"arr\": [1, 2]}")));
    }

    @Test
    public void itemsOfAnotherTypeInAUnionReadAsObjects() throws Exception {
        // The items start as objects, so an item of another type has its value only in its own type's columns
        check(root("a", arr(rec("i", "c", ANY))),
                List.of(List.of("{\"id\": 1, \"a\": [{\"b\": \"s\"}]}", "{\"id\": 2, \"a\": [[], 69, null]}"),
                        List.of("{\"id\": 3, \"a\": [{\"b\": \"t\", \"c\": 1}]}")));
        check(root("a", arr(rec("i", "b", ANY))), List.of(List.of("{\"id\": 1, \"a\": [{\"c\": null}, [\"s1\"]]}",
                "{\"id\": 2, \"a\": [{\"b\": 1, \"c\": 5}]}")));
    }

    @Test
    public void itemsOfAnotherTypeInAUnionReadAsArrays() throws Exception {
        check(root("a", arr(arr(ANY))),
                List.of(List.of("{\"id\": 1, \"a\": [{\"c\": null}, {\"b\": null}]}"),
                        List.of("{\"id\": 2, \"a\": [\"s9\", {\"c\": null}]}"),
                        List.of("{\"id\": 3, \"a\": [[], {\"b\": null}]}")));
    }

    @Test
    public void aNullOrEmptyArrayWhoseItemsNeverHadTheField() throws Exception {
        // Where a is only null or empty, its items' one column is the one an empty array is written in
        check(root("a", arr(rec("i", "y", ANY))), List.of(List.of("{\"id\": 1, \"a\": null}", "{\"id\": 2, \"a\": []}"),
                List.of("{\"id\": 3, \"a\": [{\"b\": 1}]}", "{\"id\": 4, \"a\": null}")));
        check(root("a", arr(rec("i", "y", ANY))),
                List.of(List.of("{\"id\": 1, \"a\": 36}", "{\"id\": 2, \"a\": null}", "{\"id\": 3, \"a\": []}"),
                        List.of("{\"id\": 4, \"a\": {\"b\": 1}}", "{\"id\": 5, \"a\": null}")));
    }

    @Test
    public void aUnionFirstChildIsReadThroughItsOriginalTypeOnly() throws Exception {
        StringBuilder wide = new StringBuilder("{");
        for (int i = 0; i < 200; i++) {
            wide.append(i == 0 ? "" : ", ").append("\"w").append(i).append("\": ").append(i);
        }
        wide.append("}");
        ColumnFlushHarness.Component component = new ColumnFlushHarness().writeComponent(List
                .of("{\"id\": 1, \"a\": {\"f\": 1, \"x\": 1}}", "{\"id\": 2, \"a\": {\"f\": " + wide + ", \"x\": 2}}"));
        int columns = ColumnFlushHarness.projectedColumns(component, rec("ALL", "a", rec("a", "x", ANY)), null);
        assertTrue("a.x must read x and f's original type, not all of f's types: " + columns, columns <= 2);
        int lacking = ColumnFlushHarness.projectedColumns(component, rec("ALL", "a", rec("a", "nosuch", ANY)), null);
        assertTrue("a field a lacks must read only f's original type: " + lacking, lacking <= 1);
        int asArray = ColumnFlushHarness.projectedColumns(component, rec("ALL", "a", arr(ANY)), null);
        assertTrue("an index into a must read only f's original type: " + asArray, asArray <= 1);
    }

    @Test
    public void aFirstChildThatIsAnObjectHoldingAnArray() throws Exception {
        check(root("a", arr(rec("i", "x", ANY))),
                List.of(List
                        .of("{\"id\": 1, \"a\": [{\"o\": {\"p\": [1, 2]}, \"x\": 5}, null, {\"o\": null, \"x\": 6}, "
                                + "{\"o\": {\"p\": []}}, {\"o\": {\"p\": [3]}, \"x\": null}]}")));
    }

    @Test
    public void aNullObjectOnAPageWrittenBeforeTheFieldInTheSameFlush() throws Exception {
        // One flush, no merge: x first turns up on its last page, so the pages before have no x column
        List<String> written = new ArrayList<>();
        for (int i = 0; i < 2400; i++) {
            written.add(i % 10 == 3 ? "{\"id\": " + i + ", \"a\": null}"
                    : "{\"id\": " + i + ", \"a\": {\"b\": " + i + "}}");
        }
        for (int i = 2400; i < 2500; i++) {
            written.add("{\"id\": " + i + ", \"a\": {\"b\": " + i + ", \"x\": " + i + "}}");
        }
        ARecordType requested = root("a", rec("a", "x", ANY));
        ColumnFlushHarness harness = new ColumnFlushHarness();
        ColumnFlushHarness.Component component = harness.writeComponent(written);
        assertTrue("the flush must span pages", component.pageZeros.size() > 1);
        List<String> read = new ArrayList<>();
        for (IValueReference record : harness.assembleProjected(component, requested, null)) {
            read.add(ColumnFlushHarness.jsonMarkingMissing(record));
        }
        assertEquals(project(written, requested), project(read, requested));
    }

    /**
     * Writes each batch of {@code components} to its own component, and checks a projection of {@code requested}
     * against the documents written, before and after merging the components into one.
     */
    private static void check(ARecordType requested, List<List<String>> components) throws Exception {
        List<String> written = new ArrayList<>();
        components.forEach(written::addAll);
        List<String> expected = project(written, requested);
        try (ColumnLsmHarness lsm = new ColumnLsmHarness()) {
            for (List<String> records : components) {
                lsm.insert(records);
                lsm.flush();
            }
            assertRead("before merge", expected, lsm.scanMarkingMissing(requested), requested);
            lsm.mergeAll();
            assertRead("after merge", expected, lsm.scanMarkingMissing(requested), requested);
        }
    }

    private static void assertRead(String when, List<String> expected, List<String> read, ARecordType requested)
            throws Exception {
        assertEquals(when, expected, project(read, requested));
        for (String record : read) {
            assertOnlyRequested(when + ": " + record, MAPPER.readTree(record), requested);
        }
    }

    private static void assertOnlyRequested(String message, JsonNode value, IAType requested) {
        if (requested instanceof ARecordType recordType && value.isObject()) {
            value.fieldNames().forEachRemaining(name -> {
                int field = recordType.getFieldIndex(name);
                assertTrue(name + " was not asked for, " + message, field >= 0);
                assertOnlyRequested(message, value.get(name), recordType.getFieldTypes()[field]);
            });
        } else if (requested instanceof AbstractCollectionType collectionType && value.isArray()) {
            value.forEach(item -> assertOnlyRequested(message, item, collectionType.getItemType()));
        }
    }

    /** Each record's answer to {@code requested} by row semantics, in primary key order. */
    private static List<String> project(List<String> records, ARecordType requested) throws Exception {
        List<JsonNode> parsed = new ArrayList<>();
        for (String record : records) {
            parsed.add(MAPPER.readTree(record));
        }
        parsed.sort(Comparator.comparingLong(record -> record.get("id").asLong()));
        List<String> out = new ArrayList<>();
        for (JsonNode record : parsed) {
            out.add(String.valueOf(project(record, requested)));
        }
        return out;
    }

    /** {@code requested} read out of {@code value}: a step into null is null, and Java null stands for missing. */
    private static JsonNode project(JsonNode value, IAType requested) {
        if (value == null || value.isMissingNode()) {
            return null;
        }
        if (value.isNull()) {
            return NullNode.instance;
        }
        if (requested instanceof ARecordType recordType) {
            if (!value.isObject()) {
                return null;
            }
            ObjectNode out = JsonNodeFactory.instance.objectNode();
            for (int i = 0; i < recordType.getFieldNames().length; i++) {
                JsonNode field = project(value.get(recordType.getFieldNames()[i]), recordType.getFieldTypes()[i]);
                if (field != null) {
                    out.set(recordType.getFieldNames()[i], field);
                }
            }
            return out;
        }
        if (requested instanceof AbstractCollectionType collectionType) {
            if (!value.isArray()) {
                return null;
            }
            ArrayNode out = JsonNodeFactory.instance.arrayNode();
            for (JsonNode item : value) {
                JsonNode projected = project(item, collectionType.getItemType());
                out.add(projected == null ? TextNode.valueOf(ColumnFlushHarness.MISSING_MARK) : projected);
            }
            return out;
        }
        return value;
    }

    private static ARecordType rec(String name, Object... fieldsAndTypes) {
        String[] names = new String[fieldsAndTypes.length / 2];
        IAType[] types = new IAType[fieldsAndTypes.length / 2];
        for (int i = 0; i < names.length; i++) {
            names[i] = (String) fieldsAndTypes[2 * i];
            types[i] = (IAType) fieldsAndTypes[2 * i + 1];
        }
        return new ARecordType(name, names, types, true);
    }

    /** The record type {@code {id, <fieldsAndTypes>}}. */
    private static ARecordType root(Object... fieldsAndTypes) {
        Object[] all = new Object[fieldsAndTypes.length + 2];
        all[0] = "id";
        all[1] = ANY;
        System.arraycopy(fieldsAndTypes, 0, all, 2, fieldsAndTypes.length);
        return rec("ALL", all);
    }

    private static AOrderedListType arr(IAType item) {
        return new AOrderedListType(item, "items");
    }
}
