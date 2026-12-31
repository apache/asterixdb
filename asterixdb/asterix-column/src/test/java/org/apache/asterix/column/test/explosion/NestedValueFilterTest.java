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

import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;

import java.util.List;

import org.apache.asterix.column.filter.FilterAccessorProvider;
import org.apache.asterix.column.filter.TrueColumnFilterEvaluator;
import org.apache.asterix.column.filter.iterable.IColumnIterableFilterEvaluator;
import org.apache.asterix.column.filter.iterable.evaluator.ColumnIterableFilterEvaluatorFactory;
import org.apache.asterix.column.operation.lsm.flush.FlushColumnMetadata;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * A component is not filtered on a path that may hold an array or an object there, unless no array or object could
 * satisfy the filter anyway. The runtime tests cannot tell the two apart when both return the right rows.
 */
public class NestedValueFilterTest {
    private static FlushColumnMetadata schema;

    @BeforeClass
    public static void buildSchema() throws Exception {
        schema = WideValueCollapseTest.schemaOf(List.of(
                "{\"id\": 1, \"n\": 5, \"arr\": [1], \"obj\": {\"x\": 1}, \"mix\": 5, \"nest\": [1]}",
                "{\"id\": 2, \"n\": \"a\", \"arr\": [2], \"obj\": {\"x\": 2}, \"mix\": [5], \"nest\": {\"x\": 1}}"));
    }

    @Test
    public void nestedValuesAreNotFilteredOn() throws Exception {
        for (String field : List.of("arr", "obj", "mix", "nest")) {
            assertSame(field, TrueColumnFilterEvaluator.INSTANCE, filterOn(field, false));
        }
    }

    @Test
    public void scalarsAreFilteredOn() throws Exception {
        assertNotSame(TrueColumnFilterEvaluator.INSTANCE, filterOn("n", false));
        assertNotSame("absent here", TrueColumnFilterEvaluator.INSTANCE, filterOn("none", false));
    }

    @Test
    public void aComparisonWithAConstantStillFiltersBesideNestedValues() throws Exception {
        assertNotSame(TrueColumnFilterEvaluator.INSTANCE, filterOn("mix", true));
    }

    @Test
    public void aComparisonWithAConstantDoesNotFilterWhereThereAreOnlyNestedValues() throws Exception {
        // an array in one document and an object in the other, so there is no column to compare
        assertSame(TrueColumnFilterEvaluator.INSTANCE, filterOn("nest", true));
    }

    private static IColumnIterableFilterEvaluator filterOn(String field, boolean safeOnNestedValues) throws Exception {
        FilterAccessorProvider provider = CollapsedMapFilterTest.provider(schema);
        return new ColumnIterableFilterEvaluatorFactory(CollapsedMapFilterTest.accessor(field, safeOnNestedValues))
                .create(CollapsedMapFilterTest.context(provider));
    }
}
