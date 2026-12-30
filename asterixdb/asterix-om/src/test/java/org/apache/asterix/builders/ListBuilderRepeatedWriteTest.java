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
package org.apache.asterix.builders;

import java.util.Arrays;

import org.apache.asterix.formats.nontagged.SerializerDeserializerProvider;
import org.apache.asterix.om.base.AInt64;
import org.apache.asterix.om.base.AString;
import org.apache.asterix.om.base.IAObject;
import org.apache.asterix.om.types.AOrderedListType;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.hyracks.api.dataflow.value.ISerializerDeserializer;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;
import org.junit.Assert;
import org.junit.Test;

public class ListBuilderRepeatedWriteTest {

    private static final int COUNT = 20;

    @Test
    public void openItems() throws Exception {
        assertRepeatedWrites(AOrderedListType.FULL_OPEN_ORDEREDLIST_TYPE, false);
    }

    @Test
    public void variableSizeItems() throws Exception {
        assertRepeatedWrites(new AOrderedListType(BuiltinType.ASTRING, null), false);
    }

    @Test
    public void fixedSizeItems() throws Exception {
        assertRepeatedWrites(new AOrderedListType(BuiltinType.AINT64, null), true);
    }

    /**
     * Writes one builder twice after each added item, as a running window aggregate does, and expects each write to
     * match that of a builder written only once.
     */
    private static void assertRepeatedWrites(AOrderedListType type, boolean ints) throws Exception {
        OrderedListBuilder running = new OrderedListBuilder();
        running.reset(type);
        Assert.assertArrayEquals(writtenOnce(type, ints, 0), write(running));
        for (int count = 1; count <= COUNT; count++) {
            running.addItem(item(ints, count));
            byte[] expected = writtenOnce(type, ints, count);
            Assert.assertArrayEquals(expected, write(running));
            Assert.assertArrayEquals(expected, write(running));
        }
    }

    private static byte[] writtenOnce(AOrderedListType type, boolean ints, int count) throws Exception {
        OrderedListBuilder builder = new OrderedListBuilder();
        builder.reset(type);
        for (int i = 1; i <= count; i++) {
            builder.addItem(item(ints, i));
        }
        return write(builder);
    }

    @SuppressWarnings("unchecked")
    private static ArrayBackedValueStorage item(boolean ints, int i) throws Exception {
        IAObject value = ints ? new AInt64(i) : new AString("item" + i);
        ISerializerDeserializer<IAObject> serde =
                SerializerDeserializerProvider.INSTANCE.getSerializerDeserializer(value.getType());
        ArrayBackedValueStorage storage = new ArrayBackedValueStorage();
        serde.serialize(value, storage.getDataOutput());
        return storage;
    }

    private static byte[] write(OrderedListBuilder builder) throws Exception {
        ArrayBackedValueStorage out = new ArrayBackedValueStorage();
        builder.write(out.getDataOutput(), true);
        return Arrays.copyOf(out.getByteArray(), out.getLength());
    }
}
