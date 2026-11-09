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

import static org.apache.asterix.om.util.container.ObjectFactories.RECORD_FACTORY;
import static org.apache.asterix.om.util.container.ObjectFactories.VALUE_FACTORY;

import java.io.DataOutput;
import java.io.IOException;
import java.util.Arrays;

import org.apache.asterix.dataflow.data.common.ListAccessorUtil;
import org.apache.asterix.dataflow.data.common.TaggedValueReference;
import org.apache.asterix.dataflow.data.nontagged.serde.ADoubleSerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.AFloatSerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.AInt16SerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.AInt32SerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.AInt64SerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.AInt8SerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.SerializerDeserializerUtil;
import org.apache.asterix.om.pointables.nonvisitor.RecordField;
import org.apache.asterix.om.pointables.nonvisitor.SortedRecord;
import org.apache.asterix.om.typecomputer.impl.TypeComputeUtils;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.AbstractCollectionType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.om.util.container.ListObjectPool;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.primitive.UTF8StringPointable;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;

/**
 * Encodes a value into the bytes the theta sketch hashes. It follows the engine's value hash
 * ({@code AMurmurHash3BinaryHashFunctionFamily}), so values {@code COUNT(DISTINCT)} finds equal get the same bytes,
 * but that hash cannot be used as is: it returns 32 bits, too few for many millions of distinct values, while the
 * sketch library hashes these bytes to 63 bits. A sketch also never re-checks a hash match, so the bytes keep apart
 * what the engine's hash lets collide: integers stay exact rather than becoming doubles, array items stay in order,
 * and array items and object fields are counted. The one difference from {@code COUNT(DISTINCT)} follows from that:
 * an integer and a float or double that are equal only once the integer is rounded (above 2^24 or 2^53) are two
 * values here.
 * <p>
 * Any other type, multisets included, is written as its serialized bytes: the engine's comparator and hash also
 * compare those types byte for byte, so {@code COUNT(DISTINCT)} finds {@code {{1, 2}}} and {@code {{2, 1}}}, or
 * {@code {{1}}} and {@code {{1.0}}}, distinct too.
 */
final class SketchValueEncoder {
    private static final double MIN_LONG_AS_DOUBLE = -0x1p63;
    private static final double MAX_LONG_AS_DOUBLE_EXCLUSIVE = 0x1p63;
    /** Encodings up to this length are returned in a reused array, so common values allocate nothing. */
    private static final int MAX_REUSED_LENGTH = 64;

    private final ArrayBackedValueStorage storage = new ArrayBackedValueStorage();
    private final DataOutput out = storage.getDataOutput();
    private final byte[][] reusedArrays = new byte[MAX_REUSED_LENGTH + 1][];
    private final ListObjectPool<TaggedValueReference, Void> valuePool = new ListObjectPool<>(VALUE_FACTORY);
    private final ListObjectPool<SortedRecord, ARecordType> recordPool = new ListObjectPool<>(RECORD_FACTORY);

    /**
     * @param type
     *            the static type of the value; it is needed to read closed (schema) fields and items
     * @return the encoding; the array may be reused by the next call, so it must not be kept
     */
    byte[] encode(IAType type, TaggedValueReference value) throws HyracksDataException {
        storage.reset();
        try {
            write(type, value);
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
        int length = storage.getLength();
        if (length > MAX_REUSED_LENGTH) {
            return Arrays.copyOfRange(storage.getByteArray(), storage.getStartOffset(),
                    storage.getStartOffset() + length);
        }
        byte[] result = reusedArrays[length];
        if (result == null) {
            result = new byte[length];
            reusedArrays[length] = result;
        }
        System.arraycopy(storage.getByteArray(), storage.getStartOffset(), result, 0, length);
        return result;
    }

    private void write(IAType type, TaggedValueReference value) throws IOException {
        byte[] bytes = value.getByteArray();
        int start = value.getStartOffset();
        switch (value.getTag()) {
            case MISSING:
            case NULL:
                out.writeByte(value.getTag().serialize());
                break;
            case TINYINT:
                writeInteger(AInt8SerializerDeserializer.getByte(bytes, start));
                break;
            case SMALLINT:
                writeInteger(AInt16SerializerDeserializer.getShort(bytes, start));
                break;
            case INTEGER:
                writeInteger(AInt32SerializerDeserializer.getInt(bytes, start));
                break;
            case BIGINT:
                writeInteger(AInt64SerializerDeserializer.getLong(bytes, start));
                break;
            case FLOAT:
                writeNumber(AFloatSerializerDeserializer.getFloat(bytes, start));
                break;
            case DOUBLE:
                writeNumber(ADoubleSerializerDeserializer.getDouble(bytes, start));
                break;
            case ARRAY:
                writeArray(type, value);
                break;
            case OBJECT:
                writeObject(type, value);
                break;
            default:
                out.writeByte(value.getTag().serialize());
                out.writeInt(value.getLength());
                out.write(bytes, start, value.getLength());
                break;
        }
    }

    private void writeNumber(double value) throws IOException {
        // Integers keep their exact value rather than being promoted to double (as the hash behind COUNT(DISTINCT)
        // does): COUNT(DISTINCT) re-checks hash matches with an exact comparison, but a sketch cannot, so promoting
        // would merge distinct bigints above 2^53 (e.g. 64-bit ids).
        if (value == Math.rint(value) && value >= MIN_LONG_AS_DOUBLE && value < MAX_LONG_AS_DOUBLE_EXCLUSIVE) {
            // a whole number is the same value as the integer (1 = 1.0); this also folds -0.0 into 0
            writeInteger((long) value);
        } else {
            out.writeByte(ATypeTag.SERIALIZED_DOUBLE_TYPE_TAG);
            // doubleToLongBits gives every NaN the same bits
            out.writeLong(Double.doubleToLongBits(value));
        }
    }

    private void writeInteger(long value) throws IOException {
        out.writeByte(ATypeTag.SERIALIZED_INT64_TYPE_TAG);
        out.writeLong(value);
    }

    private void writeArray(IAType type, TaggedValueReference array) throws IOException {
        IAType itemType =
                ((AbstractCollectionType) TypeComputeUtils.getActualTypeOrOpen(type, ATypeTag.ARRAY)).getItemType();
        ATypeTag itemTag = itemType.getTypeTag();
        int numItems = SerializerDeserializerUtil.getNumberOfItemsNonTagged(array);
        out.writeByte(ATypeTag.SERIALIZED_ORDEREDLIST_TYPE_TAG);
        out.writeInt(numItems);
        TaggedValueReference item = valuePool.allocate(null);
        try {
            for (int i = 0; i < numItems; i++) {
                ListAccessorUtil.getItemFromList(array, i, item, itemTag, itemTag == ATypeTag.ANY);
                write(itemType, item);
            }
        } finally {
            valuePool.free(item);
        }
    }

    private void writeObject(IAType type, TaggedValueReference object) throws IOException {
        ARecordType recordType = (ARecordType) TypeComputeUtils.getActualTypeOrOpen(type, ATypeTag.OBJECT);
        SortedRecord record = recordPool.allocate(recordType);
        TaggedValueReference fieldValue = valuePool.allocate(null);
        try {
            record.resetNonTagged(object.getByteArray(), object.getStartOffset());
            out.writeByte(ATypeTag.SERIALIZED_RECORD_TYPE_TAG);
            out.writeInt(record.size());
            // SortedRecord returns the fields sorted by name, so field order does not matter
            while (!record.isEmpty()) {
                RecordField field = record.poll();
                UTF8StringPointable name = field.getName();
                out.writeInt(name.getUTF8Length());
                out.write(name.getByteArray(), name.getCharStartOffset(), name.getUTF8Length());
                record.getFieldValue(field, fieldValue);
                write(record.getFieldType(field), fieldValue);
            }
        } finally {
            recordPool.free(record);
            valuePool.free(fieldValue);
        }
    }
}
