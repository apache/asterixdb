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
package org.apache.asterix.sketch.aggregates;

import java.util.Arrays;

import org.apache.asterix.builders.RecordBuilder;
import org.apache.asterix.dataflow.data.common.TaggedValueReference;
import org.apache.asterix.formats.nontagged.SerializerDeserializerProvider;
import org.apache.asterix.om.base.ABoolean;
import org.apache.asterix.om.base.ADate;
import org.apache.asterix.om.base.ADouble;
import org.apache.asterix.om.base.AFloat;
import org.apache.asterix.om.base.AInt16;
import org.apache.asterix.om.base.AInt32;
import org.apache.asterix.om.base.AInt64;
import org.apache.asterix.om.base.AInt8;
import org.apache.asterix.om.base.ANull;
import org.apache.asterix.om.base.AString;
import org.apache.asterix.om.base.IAObject;
import org.apache.asterix.om.pointables.base.DefaultOpenFieldType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.hyracks.api.dataflow.value.ISerializerDeserializer;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;
import org.junit.Assert;
import org.junit.Test;

public class SketchValueEncoderTest {

    private final SketchValueEncoder encoder = new SketchValueEncoder();

    @SuppressWarnings("unchecked")
    private static ArrayBackedValueStorage serialize(IAObject value) throws Exception {
        ArrayBackedValueStorage storage = new ArrayBackedValueStorage();
        ISerializerDeserializer<IAObject> serde =
                SerializerDeserializerProvider.INSTANCE.getSerializerDeserializer(value.getType());
        serde.serialize(value, storage.getDataOutput());
        return storage;
    }

    /** An open object from name/value pairs, in the given field order. */
    private static ArrayBackedValueStorage object(Object... namesAndValues) throws Exception {
        RecordBuilder builder = new RecordBuilder();
        builder.reset(DefaultOpenFieldType.NESTED_OPEN_RECORD_TYPE);
        builder.init();
        for (int i = 0; i < namesAndValues.length; i += 2) {
            builder.addField(serialize(new AString((String) namesAndValues[i])),
                    (ArrayBackedValueStorage) namesAndValues[i + 1]);
        }
        ArrayBackedValueStorage storage = new ArrayBackedValueStorage();
        builder.write(storage.getDataOutput(), true);
        return storage;
    }

    private byte[] encode(IAObject value) throws Exception {
        return encode(serialize(value));
    }

    private byte[] encode(ArrayBackedValueStorage storage) throws Exception {
        byte[] bytes = storage.getByteArray();
        TaggedValueReference ref = new TaggedValueReference();
        ref.set(bytes, 1, storage.getLength() - 1, ATypeTag.VALUE_TYPE_MAPPING[bytes[0]]);
        byte[] encoded = encoder.encode(BuiltinType.ANY, ref);
        // the encoder reuses its output array, so copy it before the next call
        return Arrays.copyOf(encoded, encoded.length);
    }

    private void assertSame(IAObject a, IAObject b) throws Exception {
        Assert.assertArrayEquals(a + " vs " + b, encode(a), encode(b));
    }

    private void assertDifferent(IAObject a, IAObject b) throws Exception {
        Assert.assertFalse(a + " vs " + b, Arrays.equals(encode(a), encode(b)));
    }

    @Test
    public void numbersAreEqualByValue() throws Exception {
        IAObject one = new AInt64(1);
        assertSame(one, new AInt8((byte) 1));
        assertSame(one, new AInt16((short) 1));
        assertSame(one, new AInt32(1));
        assertSame(one, new AFloat(1f));
        assertSame(one, new ADouble(1.0));
        assertSame(new AInt64(0), new ADouble(-0.0));
        assertSame(new ADouble(Double.NaN), new AFloat(Float.NaN));
        assertDifferent(new ADouble(2.5), new AInt64(2));
        assertDifferent(new AFloat(0.1f), new ADouble(0.1));
    }

    @Test
    public void differentTypesNeverCollide() throws Exception {
        IAObject one = new AInt64(1);
        assertDifferent(one, new AString("1"));
        assertDifferent(one, new AString(""));
        assertDifferent(one, ABoolean.TRUE);
        assertDifferent(one, new ADate(1));
        assertDifferent(new AString(""), ABoolean.FALSE);
    }

    @Test
    public void objectsIgnoreFieldOrderAndCompareValues() throws Exception {
        ArrayBackedValueStorage one = serialize(new AInt64(1));
        ArrayBackedValueStorage oneDouble = serialize(new ADouble(1.0));
        ArrayBackedValueStorage two = serialize(new AInt64(2));
        Assert.assertArrayEquals(encode(object("a", one, "b", two)), encode(object("b", two, "a", one)));
        Assert.assertArrayEquals(encode(object("a", one, "b", two)), encode(object("a", oneDouble, "b", two)));
        Assert.assertArrayEquals(encode(object("x", object("p", one, "q", two))),
                encode(object("x", object("q", two, "p", one))));
        Assert.assertFalse(Arrays.equals(encode(object("a", one)), encode(object("b", one))));
        Assert.assertFalse(Arrays.equals(encode(object("ab", one)), encode(object("a", one, "b", one))));
        Assert.assertFalse(Arrays.equals(encode(object("a", serialize(ANull.NULL))), encode(object())));
    }

    @Test
    public void stringsAreEqualByContent() throws Exception {
        assertSame(new AString("user_1"), new AString("user_1"));
        assertDifferent(new AString("user_1"), new AString("user_10"));
        assertDifferent(new AString(""), new AString(" "));
    }
}
