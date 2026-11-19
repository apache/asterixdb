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
package org.apache.asterix.external.input.record.reader.iceberg;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.LongFunction;

import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeSet;
import org.junit.Assert;
import org.junit.Test;

/**
 * The compact form of a shared set of {@code int} or {@code long} keys must decide exactly as Iceberg's set does, which
 * is the oracle here.
 */
public class SharedKeySetTest {

    private static final long[] EDGES =
            { 0, 1, -1, Integer.MIN_VALUE, Integer.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE, 1L << 32, -(1L << 32) };

    @Test
    public void longKeysDecideAsIcebergsSet() {
        assertSameAsIceberg(Types.LongType.get(), v -> v, false);
    }

    @Test
    public void intKeysDecideAsIcebergsSet() {
        assertSameAsIceberg(Types.IntegerType.get(), v -> (int) v, false);
    }

    @Test
    public void nullKeysDecideAsIcebergsSet() {
        assertSameAsIceberg(Types.LongType.get(), v -> v, true);
        assertSameAsIceberg(Types.IntegerType.get(), v -> (int) v, true);
    }

    @Test
    public void onlyOneIntOrLongColumnIsCompacted() {
        Assert.assertTrue(compacted(key(Types.LongType.get())));
        Assert.assertTrue(compacted(key(Types.IntegerType.get())));
        for (Type type : List.of(Types.DateType.get(), Types.TimeType.get(), Types.TimestampType.withoutZone(),
                Types.TimestampType.withZone(), Types.TimestampNanoType.withoutZone(), Types.StringType.get(),
                Types.DecimalType.of(9, 2), Types.DoubleType.get(), Types.UUIDType.get())) {
            Assert.assertFalse(type.toString(), compacted(key(type)));
        }
        Schema twoColumns = new Schema(Types.NestedField.optional(1, "a", Types.LongType.get()),
                Types.NestedField.optional(2, "b", Types.LongType.get()));
        Assert.assertFalse("two columns", compacted(twoColumns));
    }

    private static boolean compacted(Schema key) {
        return SharedEqualityDeletes.KeySet.of(StructLikeSet.create(key.asStruct()),
                key) instanceof SharedEqualityDeletes.IntegralKeys;
    }

    private static void assertSameAsIceberg(Type type, LongFunction<Object> value, boolean withNull) {
        Schema key = key(type);
        Random random = new Random(42);
        StructLikeSet iceberg = StructLikeSet.create(key.asStruct());
        List<Object> probes = new ArrayList<>();
        for (long edge : EDGES) {
            probes.add(value.apply(edge));
        }
        for (int i = 0; i < 20_000; i++) {
            Object v = value.apply(random.nextLong());
            probes.add(v);
            if (i % 2 == 0) {
                iceberg.add(row(key, v));
            }
        }
        for (int i = 0; i < EDGES.length; i += 2) {
            iceberg.add(row(key, value.apply(EDGES[i])));
        }
        if (withNull) {
            iceberg.add(row(key, null));
        }
        probes.add(null);

        SharedEqualityDeletes.KeySet compact = SharedEqualityDeletes.KeySet.of(iceberg, key);
        Assert.assertTrue(compact instanceof SharedEqualityDeletes.IntegralKeys);
        for (Object probe : probes) {
            Record row = row(key, probe);
            Assert.assertEquals(type + " key " + probe, iceberg.contains(row), compact.contains(row));
        }
    }

    private static Schema key(Type type) {
        return new Schema(Types.NestedField.optional(1, "id", type));
    }

    private static Record row(Schema key, Object value) {
        Record record = GenericRecord.create(key);
        record.set(0, value);
        return record;
    }
}
