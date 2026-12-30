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
package org.apache.asterix.dataflow.data.common;

import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.exceptions.RuntimeDataException;
import org.apache.asterix.dataflow.data.nontagged.serde.ADoubleSerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.AFloatSerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.AInt16SerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.AInt32SerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.AInt64SerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.AInt8SerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.AOrderedListSerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.ARecordSerializerDeserializer;
import org.apache.asterix.dataflow.data.nontagged.serde.SerializerDeserializerUtil;
import org.apache.asterix.formats.nontagged.BinaryComparatorFactoryProvider;
import org.apache.asterix.om.exceptions.ExceptionUtil;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.AUnionType;
import org.apache.asterix.om.types.EnumDeserializer;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.om.utils.RecordUtil;
import org.apache.hyracks.api.dataflow.value.IBinaryComparator;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.util.string.UTF8StringUtil;

public final class SparseVectorAccessor {

    public enum Status {
        VALID,
        MISSING,
        NULL,
        NOT_A_LIST,
        LENGTH_MISMATCH
    }

    private static final String EXPECTED_INDEX_TYPES = ExceptionUtil
            .toExpectedTypeString(new byte[] { ATypeTag.SERIALIZED_INT8_TYPE_TAG, ATypeTag.SERIALIZED_INT16_TYPE_TAG,
                    ATypeTag.SERIALIZED_INT32_TYPE_TAG, ATypeTag.SERIALIZED_INT64_TYPE_TAG });
    private static final String EXPECTED_VALUE_TYPES = ExceptionUtil
            .toExpectedTypeString(new byte[] { ATypeTag.SERIALIZED_INT8_TYPE_TAG, ATypeTag.SERIALIZED_INT16_TYPE_TAG,
                    ATypeTag.SERIALIZED_INT32_TYPE_TAG, ATypeTag.SERIALIZED_INT64_TYPE_TAG,
                    ATypeTag.SERIALIZED_FLOAT_TYPE_TAG, ATypeTag.SERIALIZED_DOUBLE_TYPE_TAG });

    private final Field indices;
    private final Field values;
    private byte[] data;
    private int size;
    private byte mismatchTag;

    public SparseVectorAccessor(ARecordType recordType) {
        indices = new Field(recordType, "indices");
        values = new Field(recordType, "values");
    }

    /**
     * Locates both lists. Missing takes precedence over null, and null over a type mismatch.
     */
    public Status reset(byte[] record, int start, int length) throws HyracksDataException {
        data = record;
        Status indicesStatus = indices.locate(record, start, length);
        Status valuesStatus = values.locate(record, start, length);
        if (indicesStatus == Status.MISSING || valuesStatus == Status.MISSING) {
            return Status.MISSING;
        }
        if (indicesStatus == Status.NULL || valuesStatus == Status.NULL) {
            return Status.NULL;
        }
        if (indicesStatus == Status.NOT_A_LIST || valuesStatus == Status.NOT_A_LIST) {
            mismatchTag = indicesStatus == Status.NOT_A_LIST ? indices.tag : values.tag;
            return Status.NOT_A_LIST;
        }
        size = AOrderedListSerializerDeserializer.getNumberOfItems(record, indices.listOffset);
        if (size != AOrderedListSerializerDeserializer.getNumberOfItems(record, values.listOffset)) {
            return Status.LENGTH_MISMATCH;
        }
        return Status.VALID;
    }

    public byte getMismatchTag() {
        return mismatchTag;
    }

    public int size() {
        return size;
    }

    public long getIndex(int i) throws HyracksDataException {
        int pos = SerializerDeserializerUtil.getItemOffset(data, indices.listOffset, i);
        byte tag = indices.itemTag;
        if (tag == ATypeTag.SERIALIZED_ANY_TYPE_TAG) {
            tag = data[pos++];
        }
        return switch (EnumDeserializer.ATYPETAGDESERIALIZER.deserialize(tag)) {
            case TINYINT -> AInt8SerializerDeserializer.getByte(data, pos);
            case SMALLINT -> AInt16SerializerDeserializer.getShort(data, pos);
            case INTEGER -> AInt32SerializerDeserializer.getInt(data, pos);
            case BIGINT -> AInt64SerializerDeserializer.getLong(data, pos);
            default -> throw new RuntimeDataException(ErrorCode.TYPE_MISMATCH_GENERIC, EXPECTED_INDEX_TYPES,
                    EnumDeserializer.ATYPETAGDESERIALIZER.deserialize(tag));
        };
    }

    public double getValue(int i) throws HyracksDataException {
        int pos = SerializerDeserializerUtil.getItemOffset(data, values.listOffset, i);
        byte tag = values.itemTag;
        if (tag == ATypeTag.SERIALIZED_ANY_TYPE_TAG) {
            tag = data[pos++];
        }
        return switch (EnumDeserializer.ATYPETAGDESERIALIZER.deserialize(tag)) {
            case TINYINT -> AInt8SerializerDeserializer.getByte(data, pos);
            case SMALLINT -> AInt16SerializerDeserializer.getShort(data, pos);
            case INTEGER -> AInt32SerializerDeserializer.getInt(data, pos);
            case BIGINT -> AInt64SerializerDeserializer.getLong(data, pos);
            case FLOAT -> AFloatSerializerDeserializer.getFloat(data, pos);
            case DOUBLE -> ADoubleSerializerDeserializer.getDouble(data, pos);
            default -> throw new RuntimeDataException(ErrorCode.TYPE_MISMATCH_GENERIC, EXPECTED_VALUE_TYPES,
                    EnumDeserializer.ATYPETAGDESERIALIZER.deserialize(tag));
        };
    }

    private static final class Field {
        private final int closedIndex;
        private final byte closedTag;
        private final int nullBitmapSize;
        private final boolean recordIsOpen;
        private final byte[] name;
        private final int nameUtfLength;
        private final int nameUtfMetaLength;
        private final int nameHash;
        private final IBinaryComparator nameComparator =
                BinaryComparatorFactoryProvider.UTF8STRING_POINTABLE_INSTANCE.createBinaryComparator();
        private int listOffset;
        private byte itemTag;
        private byte tag;

        private Field(ARecordType recordType, String fieldName) {
            closedIndex = recordType.getFieldIndex(fieldName);
            IAType closedType = closedIndex < 0 ? null : recordType.getFieldTypes()[closedIndex];
            if (closedType != null && closedType.getTypeTag() == ATypeTag.UNION) {
                closedType = ((AUnionType) closedType).getActualType();
            }
            closedTag = closedType == null ? ATypeTag.SERIALIZED_ANY_TYPE_TAG : closedType.getTypeTag().serialize();
            nullBitmapSize = RecordUtil.computeNullBitmapSize(recordType);
            recordIsOpen = recordType.isOpen();
            byte[] utf8Name = UTF8StringUtil.writeStringToBytes(fieldName);
            name = new byte[utf8Name.length + 1];
            name[0] = ATypeTag.SERIALIZED_STRING_TYPE_TAG;
            System.arraycopy(utf8Name, 0, name, 1, utf8Name.length);
            nameUtfLength = UTF8StringUtil.getUTFLength(name, 1);
            nameUtfMetaLength = UTF8StringUtil.getNumBytesToStoreLength(nameUtfLength);
            nameHash = UTF8StringUtil.hash(name, 1);
        }

        private Status locate(byte[] record, int start, int length) throws HyracksDataException {
            int offset;
            if (closedIndex >= 0) {
                offset = ARecordSerializerDeserializer.getFieldOffsetById(record, start, closedIndex, nullBitmapSize,
                        recordIsOpen);
                if (offset < 0) {
                    return Status.MISSING;
                }
                if (offset == 0) {
                    return Status.NULL;
                }
                if (closedTag != ATypeTag.SERIALIZED_ANY_TYPE_TAG) {
                    // The item offsets include the type tag, which a declared field does not have.
                    return locateList(record, closedTag, offset - 1);
                }
            } else {
                if (!recordIsOpen) {
                    return Status.MISSING;
                }
                offset = ARecordSerializerDeserializer.getFieldOffsetByName(record, start, length, name, 0,
                        nameUtfLength, nameUtfMetaLength, nameHash, nameComparator);
                if (offset < 0) {
                    return Status.MISSING;
                }
            }
            byte valueTag = record[offset];
            if (valueTag == ATypeTag.SERIALIZED_MISSING_TYPE_TAG) {
                return Status.MISSING;
            }
            if (valueTag == ATypeTag.SERIALIZED_NULL_TYPE_TAG) {
                return Status.NULL;
            }
            return locateList(record, valueTag, offset);
        }

        private Status locateList(byte[] record, byte listTag, int offset) {
            if (listTag != ATypeTag.SERIALIZED_ORDEREDLIST_TYPE_TAG) {
                tag = listTag;
                return Status.NOT_A_LIST;
            }
            listOffset = offset;
            itemTag = record[offset + 1];
            return Status.VALID;
        }
    }
}
