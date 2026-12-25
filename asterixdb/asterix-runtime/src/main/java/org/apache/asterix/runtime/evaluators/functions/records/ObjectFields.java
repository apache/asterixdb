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
package org.apache.asterix.runtime.evaluators.functions.records;

import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.asterix.dataflow.data.nontagged.serde.AInt32SerializerDeserializer;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.EnumDeserializer;
import org.apache.asterix.om.utils.NonTaggedFormatUtil;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.data.std.primitive.VoidPointable;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;

/**
 * The top-level fields of a fully open object, read straight from its serialized form without parsing any value, in
 * the order {@link org.apache.asterix.om.pointables.ARecordVisitablePointable} visits them: the order they are
 * stored in. Names are tagged copies; values point into the input. Not thread-safe.
 */
final class ObjectFields {
    private final ArrayBackedValueStorage taggedNames = new ArrayBackedValueStorage();
    private final List<VoidPointable> namePool = new ArrayList<>();
    private final List<VoidPointable> valuePool = new ArrayList<>();
    private final List<IPointable> names = new ArrayList<>();
    private final List<IPointable> values = new ArrayList<>();
    private int[] nameStarts = new int[8];

    /**
     * @return whether objects of {@code type} can be read: it has no closed fields, and it gives its open fields no
     *         order, which would otherwise decide the order they are visited in
     */
    static boolean canRead(ARecordType type) {
        return type != null && type.isOpen() && type.getFieldNames().length == 0 && type.getAllOrderedFields() == null;
    }

    /**
     * @param bytes
     *            the array holding an object of a type {@link #canRead} accepts
     * @param start
     *            the offset of the object's type tag
     */
    void read(byte[] bytes, int start) throws HyracksDataException {
        names.clear();
        values.clear();
        taggedNames.reset();
        // the object's tag and length are followed by whether it has open fields and, if so, where they begin
        if (bytes[start + 5] == 0) {
            return;
        }
        int openPartOffset = start + AInt32SerializerDeserializer.getInt(bytes, start + 6);
        int numOpenFields = AInt32SerializerDeserializer.getInt(bytes, openPartOffset);
        // skip the (hash, offset) pair of each field, which is sorted by hash rather than in stored order
        int fieldOffset = openPartOffset + 4 + 8 * numOpenFields;
        if (nameStarts.length < numOpenFields + 1) {
            nameStarts = Arrays.copyOf(nameStarts, numOpenFields + 1);
        }
        DataOutput nameOut = taggedNames.getDataOutput();
        try {
            for (int i = 0; i < numOpenFields; i++) {
                int nameLength = NonTaggedFormatUtil.getFieldValueLength(bytes, fieldOffset, ATypeTag.STRING, false);
                nameStarts[i] = taggedNames.getLength();
                nameOut.writeByte(ATypeTag.SERIALIZED_STRING_TYPE_TAG);
                nameOut.write(bytes, fieldOffset, nameLength);
                fieldOffset += nameLength;
                ATypeTag typeTag = EnumDeserializer.ATYPETAGDESERIALIZER.deserialize(bytes[fieldOffset]);
                int valueLength = NonTaggedFormatUtil.getFieldValueLength(bytes, fieldOffset, typeTag, true) + 1;
                values.add(pooled(valuePool, i, bytes, fieldOffset, valueLength));
                fieldOffset += valueLength;
            }
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
        nameStarts[numOpenFields] = taggedNames.getLength();
        // the names are set only now: writing them may have moved the array they are in
        for (int i = 0; i < numOpenFields; i++) {
            names.add(
                    pooled(namePool, i, taggedNames.getByteArray(), nameStarts[i], nameStarts[i + 1] - nameStarts[i]));
        }
    }

    /**
     * @return the tagged names of the fields last read, valid until the next read
     */
    List<IPointable> names() {
        return names;
    }

    /**
     * @return the tagged values of the fields last read, valid until the next read and while the input is unchanged
     */
    List<IPointable> values() {
        return values;
    }

    private static IPointable pooled(List<VoidPointable> pool, int i, byte[] bytes, int start, int length) {
        if (i == pool.size()) {
            pool.add(new VoidPointable());
        }
        VoidPointable pointable = pool.get(i);
        pointable.set(bytes, start, length);
        return pointable;
    }
}
