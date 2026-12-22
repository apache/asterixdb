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
package org.apache.asterix.external.util.iceberg;

import java.math.BigDecimal;
import java.math.BigInteger;

import org.apache.iceberg.variants.PhysicalType;
import org.apache.iceberg.variants.VariantValue;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type.Repetition;
import org.apache.parquet.schema.Types;
import org.junit.Assert;
import org.junit.Test;

/**
 * The conversion of a shredded {@code typed_value} column's statistics into the {@code VARIANT} value they bound. A
 * type is converted only when the statistics are in the order the evaluator compares in; every other type must yield
 * no bound, which keeps the row group.
 */
public class VariantRowGroupBoundsTest {

    private static PrimitiveType type(PrimitiveTypeName name, LogicalTypeAnnotation annotation) {
        return Types.primitive(name, Repetition.OPTIONAL).as(annotation).named("typed_value");
    }

    private static PrimitiveType fixed(int length, LogicalTypeAnnotation annotation) {
        return Types.primitive(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, Repetition.OPTIONAL).length(length)
                .as(annotation).named("typed_value");
    }

    private static void assertBound(PhysicalType expectedType, Object expectedValue, PrimitiveType type, Object stat) {
        VariantValue value = VariantRowGroupBounds.toVariant(type, stat);
        Assert.assertNotNull(type.toString(), value);
        Assert.assertEquals(type.toString(), expectedType, value.type());
        Assert.assertEquals(type.toString(), expectedValue, value.asPrimitive().get());
    }

    private static void assertNoBound(PrimitiveType type, Object stat) {
        Assert.assertNull(type.toString(), VariantRowGroupBounds.toVariant(type, stat));
    }

    @Test
    public void integers() {
        assertBound(PhysicalType.INT32, 7, type(PrimitiveTypeName.INT32, null), 7);
        assertBound(PhysicalType.INT8, (byte) -3, type(PrimitiveTypeName.INT32, LogicalTypeAnnotation.intType(8, true)),
                -3);
        assertBound(PhysicalType.INT16, (short) 2025,
                type(PrimitiveTypeName.INT32, LogicalTypeAnnotation.intType(16, true)), 2025);
        assertBound(PhysicalType.INT32, -9, type(PrimitiveTypeName.INT32, LogicalTypeAnnotation.intType(32, true)), -9);
        assertBound(PhysicalType.INT64, 1L << 40, type(PrimitiveTypeName.INT64, null), 1L << 40);
        assertBound(PhysicalType.INT64, -5L, type(PrimitiveTypeName.INT64, LogicalTypeAnnotation.intType(64, true)),
                -5L);
    }

    /** Unsigned statistics are in unsigned order, which reverses negative values. */
    @Test
    public void unsignedIntegersHaveNoBound() {
        assertNoBound(type(PrimitiveTypeName.INT32, LogicalTypeAnnotation.intType(8, false)), 1);
        assertNoBound(type(PrimitiveTypeName.INT32, LogicalTypeAnnotation.intType(16, false)), 1);
        assertNoBound(type(PrimitiveTypeName.INT32, LogicalTypeAnnotation.intType(32, false)), 1);
        assertNoBound(type(PrimitiveTypeName.INT64, LogicalTypeAnnotation.intType(64, false)), 1L);
    }

    @Test
    public void floatingPointAndBoolean() {
        assertBound(PhysicalType.FLOAT, 1.5f, type(PrimitiveTypeName.FLOAT, null), 1.5f);
        assertBound(PhysicalType.DOUBLE, -0.0d, type(PrimitiveTypeName.DOUBLE, null), -0.0d);
        assertBound(PhysicalType.BOOLEAN_TRUE, true, type(PrimitiveTypeName.BOOLEAN, null), true);
        assertBound(PhysicalType.BOOLEAN_FALSE, false, type(PrimitiveTypeName.BOOLEAN, null), false);
    }

    @Test
    public void decimals() {
        LogicalTypeAnnotation small = LogicalTypeAnnotation.decimalType(2, 9);
        assertBound(PhysicalType.DECIMAL4, new BigDecimal("-12.34"), type(PrimitiveTypeName.INT32, small), -1234);
        LogicalTypeAnnotation medium = LogicalTypeAnnotation.decimalType(3, 18);
        assertBound(PhysicalType.DECIMAL8, new BigDecimal("123456789012.345"), type(PrimitiveTypeName.INT64, medium),
                123456789012345L);
        LogicalTypeAnnotation large = LogicalTypeAnnotation.decimalType(4, 38);
        BigInteger unscaled = new BigInteger("-12345678901234567890123456");
        byte[] bytes = new byte[16];
        byte[] raw = unscaled.toByteArray();
        java.util.Arrays.fill(bytes, (byte) 0xFF);
        System.arraycopy(raw, 0, bytes, bytes.length - raw.length, raw.length);
        VariantValue value = VariantRowGroupBounds.toVariant(fixed(16, large), Binary.fromConstantByteArray(bytes));
        Assert.assertNotNull(value);
        Assert.assertEquals(new BigDecimal(unscaled, 4), value.asPrimitive().get());
        // Iceberg writes a DECIMAL16 typed_value as variable-length BINARY with the minimal two's complement bytes
        Binary minimal = Binary.fromConstantByteArray(raw);
        VariantValue fromBinary = VariantRowGroupBounds.toVariant(type(PrimitiveTypeName.BINARY, large), minimal);
        Assert.assertNotNull(fromBinary);
        Assert.assertEquals(new BigDecimal(unscaled, 4), fromBinary.asPrimitive().get());
        Assert.assertNull(VariantRowGroupBounds.toVariant(type(PrimitiveTypeName.BINARY, null), minimal));
    }

    @Test
    public void temporal() {
        assertBound(PhysicalType.DATE, 19_000, type(PrimitiveTypeName.INT32, LogicalTypeAnnotation.dateType()), 19_000);
        assertBound(PhysicalType.TIME, 3_600_000_000L,
                type(PrimitiveTypeName.INT64, LogicalTypeAnnotation.timeType(false, TimeUnit.MICROS)), 3_600_000_000L);
        assertBound(PhysicalType.TIMESTAMPTZ, 42L,
                type(PrimitiveTypeName.INT64, LogicalTypeAnnotation.timestampType(true, TimeUnit.MICROS)), 42L);
        assertBound(PhysicalType.TIMESTAMPNTZ, 42L,
                type(PrimitiveTypeName.INT64, LogicalTypeAnnotation.timestampType(false, TimeUnit.MICROS)), 42L);
        assertBound(PhysicalType.TIMESTAMPTZ_NANOS, 42L,
                type(PrimitiveTypeName.INT64, LogicalTypeAnnotation.timestampType(true, TimeUnit.NANOS)), 42L);
        assertBound(PhysicalType.TIMESTAMPNTZ_NANOS, 42L,
                type(PrimitiveTypeName.INT64, LogicalTypeAnnotation.timestampType(false, TimeUnit.NANOS)), 42L);
    }

    /** No VARIANT type is stored this way, so the statistics are not of a value the evaluator knows how to compare. */
    @Test
    public void unitsVariantDoesNotUseHaveNoBound() {
        assertNoBound(type(PrimitiveTypeName.INT64, LogicalTypeAnnotation.timestampType(true, TimeUnit.MILLIS)), 1L);
        assertNoBound(type(PrimitiveTypeName.INT64, LogicalTypeAnnotation.timeType(false, TimeUnit.NANOS)), 1L);
        assertNoBound(type(PrimitiveTypeName.INT32, LogicalTypeAnnotation.timeType(false, TimeUnit.MILLIS)), 1);
    }

    @Test
    public void strings() {
        assertBound(PhysicalType.STRING, "kd-003000",
                type(PrimitiveTypeName.BINARY, LogicalTypeAnnotation.stringType()), Binary.fromString("kd-003000"));
        assertBound(PhysicalType.STRING, "😀", type(PrimitiveTypeName.BINARY, LogicalTypeAnnotation.stringType()),
                Binary.fromString("😀"));
    }

    /** A bound cut inside a character, or bytes that are not UTF-8, must not become a bound with U+FFFD in it. */
    @Test
    public void malformedUtf8HasNoBound() {
        PrimitiveType string = type(PrimitiveTypeName.BINARY, LogicalTypeAnnotation.stringType());
        byte[] euro = "a\u20ac".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertNoBound(string, Binary.fromConstantByteArray(java.util.Arrays.copyOf(euro, euro.length - 1)));
        assertNoBound(string, Binary.fromConstantByteArray(new byte[] { 'k', (byte) 0xff }));
        assertNoBound(string, Binary.fromConstantByteArray(new byte[] { (byte) 0xed, (byte) 0xa0, (byte) 0x80 }));
        assertBound(PhysicalType.STRING, "a\u20ac", string, Binary.fromConstantByteArray(euro));
        assertBound(PhysicalType.STRING, "", string, Binary.fromConstantByteArray(new byte[0]));
    }

    @Test
    public void binaryUuidAndUnannotatedBytesHaveNoBound() {
        assertNoBound(type(PrimitiveTypeName.BINARY, null), Binary.fromString("x"));
        assertNoBound(fixed(16, LogicalTypeAnnotation.uuidType()), Binary.fromConstantByteArray(new byte[16]));
        assertNoBound(fixed(4, null), Binary.fromConstantByteArray(new byte[4]));
    }

    @Test
    public void missingStatisticsHaveNoBound() {
        assertNoBound(type(PrimitiveTypeName.INT32, null), null);
        Assert.assertNull(VariantRowGroupBounds.toVariant(null, 1));
    }
}
