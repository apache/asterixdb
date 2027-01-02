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
package org.apache.asterix.external.parser;

import static org.apache.asterix.om.pointables.base.DefaultOpenFieldType.NESTED_OPEN_AORDERED_LIST_TYPE;
import static org.apache.hyracks.api.util.ExceptionUtils.getMessageOrToString;

import java.io.DataOutput;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.asterix.builders.IARecordBuilder;
import org.apache.asterix.builders.IAsterixListBuilder;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.exceptions.RuntimeDataException;
import org.apache.asterix.external.api.IExternalDataRuntimeContext;
import org.apache.asterix.external.api.IRawRecord;
import org.apache.asterix.external.api.IRecordDataParser;
import org.apache.asterix.external.input.filter.embedder.IExternalFilterValueEmbedder;
import org.apache.asterix.external.input.record.reader.iceberg.converter.IcebergConverterContext;
import org.apache.asterix.external.util.ExternalDataConstants;
import org.apache.asterix.external.util.MillisecondChronon;
import org.apache.asterix.external.util.TimestampZoneProjector;
import org.apache.asterix.external.util.TimestampZoneProjector.TimestampUnit;
import org.apache.asterix.external.util.iceberg.RequestedVariantPaths;
import org.apache.asterix.external.util.iceberg.VariantProjectionPlan;
import org.apache.asterix.om.base.ABoolean;
import org.apache.asterix.om.base.ANull;
import org.apache.asterix.om.pointables.base.DefaultOpenFieldType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.api.IMutableValueStorage;
import org.apache.hyracks.data.std.api.IValueReference;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.variants.PhysicalType;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantArray;
import org.apache.iceberg.variants.VariantObject;
import org.apache.iceberg.variants.VariantValue;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class IcebergParquetDataParser extends AbstractDataParser implements IRecordDataParser<Record> {
    private static final Logger LOGGER = LogManager.getLogger();
    private final IcebergConverterContext parserContext;
    private final IExternalFilterValueEmbedder valueEmbedder;
    private final Schema projectedSchema;
    private final TimestampZoneProjector timestampZoneProjector;
    /**
     * The sub-fields of each variant column the query reads, from the same plan the reader clips Parquet columns with.
     * Without it every field of a variant object is converted, though the query may read only a few of them, and that
     * conversion dominated the cost of reading a serialized or partially shredded variant.
     */
    private final VariantProjectionPlan variantPlan;

    public IcebergParquetDataParser(IExternalDataRuntimeContext context, Map<String, String> conf,
            Schema projectedSchema) {
        parserContext = new IcebergConverterContext(conf, context.getTaskContext().getWarningCollector());
        valueEmbedder = context.getValueEmbedder();
        this.projectedSchema = projectedSchema;
        timestampZoneProjector = new TimestampZoneProjector(parserContext.getTimeZoneId());
        variantPlan = buildVariantPlan(projectedSchema, conf);
    }

    // Converting a variant whole is always correct, so a plan that cannot be built only costs speed.
    private static VariantProjectionPlan buildVariantPlan(Schema projectedSchema, Map<String, String> conf) {
        if (projectedSchema == null) {
            return VariantProjectionPlan.none();
        }
        try {
            return VariantProjectionPlan.from(projectedSchema, conf);
        } catch (Exception e) {
            // The reader warns for the same failure; this makes a parser-only fallback diagnosable.
            LOGGER.debug("Converting VARIANT values whole: the requested-fields plan could not be built", e);
            return VariantProjectionPlan.none();
        }
    }

    /**
     * Finds the first column, at any depth, that a scan of {@code schema} cannot read: GEOMETRY and GEOGRAPHY. An
     * UNKNOWN column holds only nulls and is readable.
     *
     * @param schema the columns a scan reads
     * @return the column's field id, or {@code null} if every column can be read; its type is
     *         {@link Schema#findType(int)} and its full name, such as {@code st.v}, {@link Schema#findColumnName(int)}
     */
    public static Integer findUnsupportedColumn(Schema schema) {
        Map<Integer, Types.NestedField> fields = TypeUtil.indexById(schema.asStruct());
        return fields.keySet().stream().sorted().filter(id -> isUnsupported(fields.get(id).type().typeId())).findFirst()
                .orElse(null);
    }

    private static boolean isUnsupported(Type.TypeID typeId) {
        return typeId == Type.TypeID.GEOMETRY || typeId == Type.TypeID.GEOGRAPHY;
    }

    @Override
    public boolean parse(IRawRecord<? extends Record> record, DataOutput out) throws HyracksDataException {
        try {
            parseRootObject(record.get(), out);
            valueEmbedder.reset();
            return true;
        } catch (HyracksDataException e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            throw RuntimeDataException.create(ErrorCode.EXTERNAL_SOURCE_ERROR, e, getMessageOrToString(e));
        }
    }

    // Look up fields by name, not index, here and in parseObject: records are materialized against the reader's
    // schema, which can hold columns projectedSchema lacks (the delete filter's equality and position columns at the
    // top level, and equality keys inside structs), so positional access would misalign.
    private void parseRootObject(Record record, DataOutput out) throws IOException {
        IMutableValueStorage valueBuffer = parserContext.enterObject();
        IARecordBuilder objectBuilder = parserContext.getObjectBuilder(DefaultOpenFieldType.NESTED_OPEN_RECORD_TYPE);
        valueEmbedder.enterObject();
        List<NestedField> fields = projectedSchema.columns();
        for (NestedField field : fields) {
            String fieldName = field.name();
            Type fieldType = field.type();
            Object fieldValue = record.getField(fieldName);
            ATypeTag typeTag = getTypeTag(fieldType, fieldValue, parserContext);
            IValueReference value;
            if (valueEmbedder.shouldEmbed(fieldName, typeTag)) {
                value = valueEmbedder.getEmbeddedValue();
            } else {
                valueBuffer.reset();
                parseFieldValue(field, fieldValue, valueBuffer.getDataOutput());
                value = valueBuffer;
            }

            if (value != null) {
                // Ignore missing values
                objectBuilder.addField(parserContext.getSerializedFieldName(fieldName), value);
            }
        }

        embedMissingValues(objectBuilder, parserContext, valueEmbedder);
        objectBuilder.write(out, true);
        valueEmbedder.exitObject();
        parserContext.exitObject(valueBuffer, null, objectBuilder);
    }

    private void parseValue(Type fieldType, Object value, DataOutput out) throws IOException {
        if (value == null) {
            serializeNull(out);
            return;
        }

        switch (fieldType.typeId()) {
            case BOOLEAN:
                serializeBoolean(value, out);
                return;
            case INTEGER:
                serializeInteger(value, out);
                return;
            case LONG:
                serializeLong(value, out);
                return;
            case FLOAT:
                serializeFloat(value, out);
                return;
            case DOUBLE:
                serializeDouble(value, out);
                return;
            case STRING:
                serializeString(value, out);
                return;
            case UUID:
                serializeUuid(value, out);
                return;
            case FIXED:
                serializeFixedBinary(value, out);
                return;
            case BINARY:
                serializeBinary(value, out);
                return;
            case DECIMAL:
                ensureDecimalToDoubleEnabled(fieldType, parserContext);
                serializeDecimal(value, out);
                return;
            case LIST:
                Types.ListType listType = fieldType.asListType();
                parseArray(listType, (List<?>) value, out);
                return;
            case STRUCT:
                parseObject((StructType) fieldType, (StructLike) value, out);
                return;
            case MAP:
                Types.MapType mapType = fieldType.asMapType();
                parseMap(mapType, (Map<?, ?>) value, out);
                return;
            case DATE:
                serializeDate(value, out);
                return;
            case TIME:
                serializeTime(value, out);
                return;
            case TIMESTAMP:
            case TIMESTAMP_NANO:
                serializeTimestamp(fieldType, value, out);
                return;
            case VARIANT:
                parseVariant((Variant) value, out);
                return;
            case GEOMETRY:
            case GEOGRAPHY:
            case UNKNOWN:
            default:
                throw createUnsupportedException(fieldType);

        }
    }

    private void parseArray(Types.ListType listType, List<?> listValues, DataOutput out) throws IOException {
        if (listValues == null) {
            serializeNull(out);
            return;
        }
        Type elementType = listType.elementType();
        final IMutableValueStorage valueBuffer = parserContext.enterCollection();
        final IAsterixListBuilder arrayBuilder = parserContext.getCollectionBuilder(NESTED_OPEN_AORDERED_LIST_TYPE);
        for (Object listValue : listValues) {
            valueBuffer.reset();
            parseValue(elementType, listValue, valueBuffer.getDataOutput());
            arrayBuilder.addItem(valueBuffer);
        }
        arrayBuilder.write(out, true);
        parserContext.exitCollection(valueBuffer, arrayBuilder);
    }

    private void parseObject(StructType schema, StructLike structLike, DataOutput out) throws IOException {
        IMutableValueStorage valueBuffer = parserContext.enterObject();
        IARecordBuilder objectBuilder = parserContext.getObjectBuilder(DefaultOpenFieldType.NESTED_OPEN_RECORD_TYPE);
        valueEmbedder.enterObject();
        List<NestedField> fields = schema.fields();
        // Both are selections of the snapshot schema, in its order, so only a wider record needs the name lookup
        Record byName = structLike instanceof Record && structLike.size() != fields.size() ? (Record) structLike : null;
        for (int i = 0; i < fields.size(); i++) {
            NestedField field = fields.get(i);
            Object fieldValue = byName != null ? byName.getField(field.name()) : structLike.get(i, Object.class);
            parseValueAndAddObjectField(valueBuffer, objectBuilder, field, fieldValue);
        }

        embedMissingValues(objectBuilder, parserContext, valueEmbedder);
        objectBuilder.write(out, true);
        valueEmbedder.exitObject();
        parserContext.exitObject(valueBuffer, null, objectBuilder);
    }

    private void parseMap(Types.MapType mapSchema, Map<?, ?> map, DataOutput out) throws IOException {
        final IMutableValueStorage item = parserContext.enterCollection();
        final IMutableValueStorage valueBuffer = parserContext.enterObject();
        IARecordBuilder objectBuilder = parserContext.getObjectBuilder(DefaultOpenFieldType.NESTED_OPEN_RECORD_TYPE);
        IAsterixListBuilder listBuilder =
                parserContext.getCollectionBuilder(DefaultOpenFieldType.NESTED_OPEN_AORDERED_LIST_TYPE);

        Type keyType = mapSchema.keyType();
        Type valueType = mapSchema.valueType();

        for (Map.Entry<?, ?> entry : map.entrySet()) {
            objectBuilder.reset(DefaultOpenFieldType.NESTED_OPEN_RECORD_TYPE);
            valueBuffer.reset();
            parseValue(keyType, entry.getKey(), valueBuffer.getDataOutput());
            objectBuilder.addField(parserContext.getSerializedFieldName("key"), valueBuffer);
            valueBuffer.reset();
            parseValue(valueType, entry.getValue(), valueBuffer.getDataOutput());
            objectBuilder.addField(parserContext.getSerializedFieldName("value"), valueBuffer);
            item.reset();
            objectBuilder.write(item.getDataOutput(), true);
            listBuilder.addItem(item);
        }

        listBuilder.write(out, true);
        parserContext.exitObject(valueBuffer, null, objectBuilder);
        parserContext.exitCollection(item, listBuilder);
    }

    // depth counts the objects and arrays enclosing a value, so a value nested N levels deep is accepted
    // with variantDepth N and the scalar at the bottom is not a level of its own.
    private void parseVariant(Variant variant, DataOutput out) throws IOException {
        parseVariantValue(variant.value(), out, 0, null);
    }

    // Keep the PhysicalType -> serialized-shape mapping here in sync with getVariantTypeTag's
    // PhysicalType -> ATypeTag mapping: getVariantTypeTag predicts what this method will write, and
    // nothing enforces that the two switches agree beyond this comment.
    /**
     * @param requested the sub-fields of this value the query reads; {@code null} or {@link RequestedVariantPaths#all()}
     *                  converts the whole value. Only an object narrows: a scalar or an array is always converted whole,
     *                  so a request that does not fit the value's shape reads what it read before.
     */
    private void parseVariantValue(VariantValue variantValue, DataOutput out, int depth,
            RequestedVariantPaths requested) throws IOException {
        int maxVariantDepth = parserContext.getMaxVariantDepth();
        if (depth > maxVariantDepth) {
            throw RuntimeDataException.create(ErrorCode.EXTERNAL_SOURCE_ERROR,
                    "Variant nesting depth exceeds the maximum supported depth of " + maxVariantDepth);
        }
        PhysicalType physicalType = variantValue.type();
        switch (physicalType) {
            case NULL:
                serializeNull(out);
                return;
            case BOOLEAN_TRUE:
                serializeBoolean(true, out);
                return;
            case BOOLEAN_FALSE:
                serializeBoolean(false, out);
                return;
            case INT8:
            case INT16:
            case INT32:
            case INT64:
                serializeLong(((Number) variantValue.asPrimitive().get()).longValue(), out);
                return;
            case FLOAT:
                serializeFloat(variantValue.asPrimitive().get(), out);
                return;
            case DOUBLE:
                serializeDouble(variantValue.asPrimitive().get(), out);
                return;
            case DECIMAL4:
            case DECIMAL8:
            case DECIMAL16:
                ensureVariantDecimalToDoubleEnabled(physicalType, parserContext);
                serializeDecimal(variantValue.asPrimitive().get(), out);
                return;
            case STRING:
                serializeString(variantValue.asPrimitive().get(), out);
                return;
            case BINARY:
                serializeBinary(variantValue.asPrimitive().get(), out);
                return;
            case DATE:
                serializeDateEpochDay((Integer) variantValue.asPrimitive().get(), out);
                return;
            case TIME:
                serializeTimeMicros((Long) variantValue.asPrimitive().get(), out);
                return;
            case TIMESTAMPTZ:
            case TIMESTAMPNTZ: {
                long epochMicros = (Long) variantValue.asPrimitive().get();
                serializeTimestampMicros(epochMicros, physicalType == PhysicalType.TIMESTAMPTZ, out);
                return;
            }
            case TIMESTAMPTZ_NANOS:
            case TIMESTAMPNTZ_NANOS: {
                long epochNanos = (Long) variantValue.asPrimitive().get();
                serializeTimestampNanos(epochNanos, physicalType == PhysicalType.TIMESTAMPTZ_NANOS, out);
                return;
            }
            case UUID:
                serializeUuid(variantValue.asPrimitive().get(), out);
                return;
            case OBJECT:
                parseVariantObject(variantValue.asObject(), out, depth, requested);
                return;
            case ARRAY:
                parseVariantArray(variantValue.asArray(), out, depth);
                return;
            default:
                throw createVariantUnsupportedException(physicalType);
        }
    }

    private void parseVariantObject(VariantObject variantObject, DataOutput out, int depth,
            RequestedVariantPaths requested) throws IOException {
        IMutableValueStorage valueBuffer = parserContext.enterObject();
        IARecordBuilder objectBuilder = parserContext.getObjectBuilder(DefaultOpenFieldType.NESTED_OPEN_RECORD_TYPE);
        if (requested == null || requested.isAll()) {
            for (String fieldName : variantObject.fieldNames()) {
                valueBuffer.reset();
                parseVariantValue(variantObject.get(fieldName), valueBuffer.getDataOutput(), depth + 1, null);
                objectBuilder.addField(parserContext.getSerializedFieldName(fieldName), valueBuffer);
            }
        } else {
            // Look up the requested names instead of walking every field: an absent one is simply not added, which
            // reads back MISSING exactly as it did when the whole object was converted.
            for (String fieldName : requested.requestedFieldNames()) {
                VariantValue fieldValue = variantObject.get(fieldName);
                if (fieldValue == null) {
                    continue;
                }
                valueBuffer.reset();
                parseVariantValue(fieldValue, valueBuffer.getDataOutput(), depth + 1, requested.child(fieldName));
                objectBuilder.addField(parserContext.getSerializedFieldName(fieldName), valueBuffer);
            }
        }
        objectBuilder.write(out, true);
        parserContext.exitObject(valueBuffer, null, objectBuilder);
    }

    private void parseVariantArray(VariantArray variantArray, DataOutput out, int depth) throws IOException {
        final IMutableValueStorage valueBuffer = parserContext.enterCollection();
        final IAsterixListBuilder arrayBuilder = parserContext.getCollectionBuilder(NESTED_OPEN_AORDERED_LIST_TYPE);
        for (int i = 0; i < variantArray.numElements(); i++) {
            valueBuffer.reset();
            parseVariantValue(variantArray.get(i), valueBuffer.getDataOutput(), depth + 1, null);
            arrayBuilder.addItem(valueBuffer);
        }
        arrayBuilder.write(out, true);
        parserContext.exitCollection(valueBuffer, arrayBuilder);
    }

    private void parseValueAndAddObjectField(IMutableValueStorage valueBuffer, IARecordBuilder objectBuilder,
            NestedField field, Object fieldValue) throws IOException {
        Type valueType = field.type();
        String fieldName = field.name();
        ATypeTag typeTag = getTypeTag(valueType, fieldValue, parserContext);
        IValueReference value;
        if (valueEmbedder.shouldEmbed(fieldName, typeTag)) {
            value = valueEmbedder.getEmbeddedValue();
        } else {
            valueBuffer.reset();
            parseFieldValue(field, fieldValue, valueBuffer.getDataOutput());
            value = valueBuffer;
        }

        if (value != null) {
            // Ignore missing values
            objectBuilder.addField(parserContext.getSerializedFieldName(fieldName), value);
        }
    }

    /**
     * Converts one struct or root field. A variant field in the plan converts only its requested sub-fields; one in a
     * list or map is not in the plan and is converted whole.
     */
    private void parseFieldValue(NestedField field, Object fieldValue, DataOutput out) throws IOException {
        if (fieldValue != null && field.type().typeId() == Type.TypeID.VARIANT) {
            parseVariantValue(((Variant) fieldValue).value(), out, 0, variantPlan.getByFieldId(field.fieldId()));
            return;
        }
        parseValue(field.type(), fieldValue, out);
    }

    private void serializeNull(DataOutput out) throws HyracksDataException {
        nullSerde.serialize(ANull.NULL, out);
    }

    private void serializeBoolean(Object value, DataOutput out) throws HyracksDataException {
        boolean booleanValue = (Boolean) value;
        booleanSerde.serialize(booleanValue ? ABoolean.TRUE : ABoolean.FALSE, out);
    }

    private void serializeInteger(Object value, DataOutput out) throws HyracksDataException {
        int intValue = (Integer) value;
        aInt64.setValue(intValue);
        int64Serde.serialize(aInt64, out);
    }

    private void serializeLong(Object value, DataOutput out) throws HyracksDataException {
        long longValue = (Long) value;
        aInt64.setValue(longValue);
        int64Serde.serialize(aInt64, out);
    }

    private void serializeFloat(Object value, DataOutput out) throws HyracksDataException {
        Float floatValue = (Float) value;
        aFloat.setValue(floatValue);
        floatSerde.serialize(aFloat, out);
    }

    private void serializeDouble(Object value, DataOutput out) throws HyracksDataException {
        double doubleValue = (Double) value;
        aDouble.setValue(doubleValue);
        doubleSerde.serialize(aDouble, out);
    }

    private void serializeUuid(Object value, DataOutput out) throws HyracksDataException {
        String uuidStr = value.toString();
        aUUID.parseUUIDString(uuidStr.toCharArray(), 0, uuidStr.length());
        uuidSerde.serialize(aUUID, out);
    }

    private void serializeString(Object value, DataOutput out) throws HyracksDataException {
        aString.setValue(value.toString());
        stringSerde.serialize(aString, out);
    }

    private void serializeDecimal(Object value, DataOutput out) throws HyracksDataException {
        // Decimal precision is capped at 38 (DECIMAL16/Iceberg's max), so magnitude is bounded by ~10^38,
        // nowhere near Double.MAX_VALUE (~1.8x10^308) — doubleValue() can never return an infinite result here.
        double doubleValue = ((BigDecimal) value).doubleValue();
        serializeDouble(doubleValue, out);
    }

    private void serializeBinary(Object value, DataOutput out) throws HyracksDataException {
        ByteBuffer byteBuffer = (ByteBuffer) value;
        if (byteBuffer.hasArray()) {
            aBinary.setValue(byteBuffer.array(), byteBuffer.arrayOffset() + byteBuffer.position(),
                    byteBuffer.remaining());
        } else {
            byte[] bytes = new byte[byteBuffer.remaining()];
            byteBuffer.duplicate().get(bytes);
            aBinary.setValue(bytes, 0, bytes.length);
        }
        binarySerde.serialize(aBinary, out);
    }

    private void serializeFixedBinary(Object value, DataOutput out) throws HyracksDataException {
        byte[] bytes = (byte[]) value;
        aBinary.setValue(bytes, 0, bytes.length);
        binarySerde.serialize(aBinary, out);
    }

    private void serializeDate(Object value, DataOutput output) throws HyracksDataException {
        serializeDateEpochDay((int) ((LocalDate) value).toEpochDay(), output);
    }

    private void serializeDateEpochDay(int epochDay, DataOutput out) throws HyracksDataException {
        if (parserContext.isDateAsInt()) {
            serializeInteger(epochDay, out);
        } else {
            aDate.setValue(epochDay);
            dateSerde.serialize(aDate, out);
        }
    }

    private void serializeTime(Object value, DataOutput output) throws HyracksDataException {
        serializeTimeMillis((int) MillisecondChronon.narrow(((LocalTime) value).toNanoOfDay(), TimeUnit.NANOSECONDS),
                output);
    }

    private void serializeTimeMillis(int timeInMillis, DataOutput out) throws HyracksDataException {
        if (parserContext.isTimeAsInt()) {
            serializeInteger(timeInMillis, out);
        } else {
            aTime.setValue(timeInMillis);
            timeSerde.serialize(aTime, out);
        }
    }

    private void serializeTimeMicros(long timeMicros, DataOutput out) throws HyracksDataException {
        serializeTimeMillis((int) MillisecondChronon.narrow(timeMicros, TimeUnit.MICROSECONDS), out);
    }

    private void serializeTimestamp(Type type, Object value, DataOutput output) throws HyracksDataException {
        switch (value) {
            case LocalDateTime localDateTime -> serializeWallClockTimestamp(type, localDateTime, output);
            case OffsetDateTime offsetDateTime -> serializeUtcAdjustedTimestamp(type, offsetDateTime, output);
            case null, default -> throw RuntimeDataException.create(ErrorCode.EXTERNAL_SOURCE_ERROR,
                    value == null ? "unexpected null value for field type (" + type + ")"
                            : "unexpected value type (" + value.getClass() + ") for field type (" + type + ")");
        }
    }

    private void serializeWallClockTimestamp(Type type, LocalDateTime localDateTime, DataOutput output)
            throws HyracksDataException {
        long epochSecond = localDateTime.toEpochSecond(ZoneOffset.UTC);
        int nano = localDateTime.getNano();
        if (isTimestampNano(type)) {
            serializeTimestampNanos(toNanos(epochSecond, nano), false, output);
        } else {
            serializeTimestampMicros(toMicros(epochSecond, nano), false, output);
        }
    }

    private void serializeUtcAdjustedTimestamp(Type type, OffsetDateTime offsetDateTime, DataOutput output)
            throws HyracksDataException {
        long epochSecond = offsetDateTime.toEpochSecond();
        int nano = offsetDateTime.getNano();
        if (isTimestampNano(type)) {
            serializeTimestampNanos(toNanos(epochSecond, nano), true, output);
        } else {
            serializeTimestampMicros(toMicros(epochSecond, nano), true, output);
        }
    }

    /**
     * The configured timezone is a <em>rendering</em> choice, so it is applied only when rendering. A
     * {@code datetime} is a zone-less wall-clock reading and takes the shift; an epoch {@code long} is an absolute
     * instant -- the same one in every zone -- and never does: shifting it would yield the epoch value of a different
     * instant, indistinguishable from a real one. Wall-clock sources ({@code utcAdjusted == false}) are never shifted
     * on either path; they were never instants to begin with.
     */
    private void serializeTimestampMicros(long epochMicros, boolean utcAdjusted, DataOutput out)
            throws HyracksDataException {
        boolean asLong = parserContext.isTimestampAsLong();
        // Shift before narrowing, not after: a zone offset is a whole number of seconds, so it moves the value by
        // whole milliseconds and the chronon boundary is the same either way -- but only this order leaves the
        // offset exact when the value is later widened back to a millisecond span.
        long value = TimestampZoneProjector.isShiftedOnRead(utcAdjusted, asLong)
                ? timestampZoneProjector.projectEpochValue(epochMicros, TimestampUnit.MICROS) : epochMicros;
        if (asLong) {
            serializeLong(value, out);
        } else {
            serializeDatetimeMillis(MillisecondChronon.narrow(value, TimeUnit.MICROSECONDS), out);
        }
    }

    private void serializeTimestampNanos(long epochNanos, boolean utcAdjusted, DataOutput out)
            throws HyracksDataException {
        boolean asLong = parserContext.isTimestampAsLong();
        long value = TimestampZoneProjector.isShiftedOnRead(utcAdjusted, asLong)
                ? timestampZoneProjector.projectEpochValue(epochNanos, TimestampUnit.NANOS) : epochNanos;
        if (asLong) {
            serializeLong(value, out);
        } else {
            serializeDatetimeMillis(MillisecondChronon.narrow(value, TimeUnit.NANOSECONDS), out);
        }
    }

    private void serializeDatetimeMillis(long epochMillis, DataOutput out) throws HyracksDataException {
        aDateTime.setValue(epochMillis);
        datetimeSerde.serialize(aDateTime, out);
    }

    private static boolean isTimestampNano(Type type) {
        return type.typeId() == Type.TypeID.TIMESTAMP_NANO;
    }

    private static long toMicros(long epochSecond, int nano) throws HyracksDataException {
        try {
            return Math.addExact(Math.multiplyExact(epochSecond, 1_000_000L), nano / 1_000L);
        } catch (ArithmeticException ex) {
            throw RuntimeDataException.create(ErrorCode.EXTERNAL_SOURCE_ERROR, ex,
                    "timestamp value overflows long representation in microseconds");
        }
    }

    // Epoch nanoseconds stored in a long overflow outside roughly 1677-09-21 to 2262-04-11
    private static long toNanos(long epochSecond, int nano) throws HyracksDataException {
        try {
            return Math.addExact(Math.multiplyExact(epochSecond, 1_000_000_000L), nano);
        } catch (ArithmeticException ex) {
            throw RuntimeDataException.create(ErrorCode.EXTERNAL_SOURCE_ERROR, ex,
                    "timestamp value overflows long representation in nanoseconds");
        }
    }

    // A VARIANT read whole (no projection, or the query asks for the whole value) converts every field, so a decimal
    // there can fail a query that never names it; naming the VARIANT keeps the message from reading as if it had.
    private static void ensureVariantDecimalToDoubleEnabled(PhysicalType type, IcebergConverterContext context)
            throws RuntimeDataException {
        if (!context.isDecimalToDoubleEnabled()) {
            throw new RuntimeDataException(ErrorCode.VARIANT_DECIMAL_WITH_OPTION, type.toString(),
                    ExternalDataConstants.IcebergOptions.DECIMAL_TO_DOUBLE);
        }
    }

    private static HyracksDataException createUnsupportedException(Type type) {
        return new RuntimeDataException(ErrorCode.TYPE_UNSUPPORTED, "Iceberg Parser", type.toString());
    }

    private static HyracksDataException createVariantUnsupportedException(PhysicalType type) {
        return new RuntimeDataException(ErrorCode.TYPE_UNSUPPORTED, "Iceberg Variant Parser", type.toString());
    }

    private static void ensureDecimalToDoubleEnabled(Type type, IcebergConverterContext context)
            throws RuntimeDataException {
        ensureDecimalToDoubleEnabled(type.toString(), context);
    }

    private static void ensureDecimalToDoubleEnabled(String typeDescription, IcebergConverterContext context)
            throws RuntimeDataException {
        if (!context.isDecimalToDoubleEnabled()) {
            throw new RuntimeDataException(ErrorCode.PARQUET_SUPPORTED_TYPE_WITH_OPTION, typeDescription,
                    ExternalDataConstants.IcebergOptions.DECIMAL_TO_DOUBLE);
        }
    }

    private static ATypeTag getTypeTag(Type type, Object value, IcebergConverterContext parserContext)
            throws HyracksDataException {
        if (value == null) {
            return ATypeTag.NULL;
        }

        return switch (type.typeId()) {
            case BOOLEAN -> ATypeTag.BOOLEAN;
            case INTEGER, LONG -> ATypeTag.BIGINT;
            case FLOAT -> ATypeTag.FLOAT;
            case DOUBLE -> ATypeTag.DOUBLE;
            case STRING -> ATypeTag.STRING;
            case UUID -> ATypeTag.UUID;
            case FIXED, BINARY -> ATypeTag.BINARY;
            case DECIMAL -> {
                ensureDecimalToDoubleEnabled(type, parserContext);
                yield ATypeTag.DOUBLE;
            }
            case STRUCT -> ATypeTag.OBJECT;
            case VARIANT -> getVariantTypeTag((Variant) value, parserContext);
            case LIST, MAP -> ATypeTag.ARRAY;
            case DATE -> {
                if (parserContext.isDateAsInt()) {
                    // Despite the "date-to-int" option name, serializeDateEpochDay actually writes via
                    // serializeInteger, which serializes as BIGINT (int64), not INTEGER (int32). Reporting
                    // BIGINT here to match the real on-wire type.
                    yield ATypeTag.BIGINT;
                } else {
                    yield ATypeTag.DATE;
                }
            }
            case TIME -> {
                if (parserContext.isTimeAsInt()) {
                    // Same as the DATE case above: "time-to-int" is serialized as BIGINT (int64) via
                    // serializeInteger, not INTEGER (int32) — reporting BIGINT to match reality.
                    yield ATypeTag.BIGINT;
                } else {
                    yield ATypeTag.TIME;
                }
            }
            case TIMESTAMP, TIMESTAMP_NANO -> {
                if (parserContext.isTimestampAsLong()) {
                    yield ATypeTag.BIGINT;
                } else {
                    yield ATypeTag.DATETIME;
                }
            }
            default -> throw createUnsupportedException(type);
        };
    }

    // Keep this PhysicalType -> ATypeTag mapping in sync with parseVariantValue's PhysicalType -> serialized-shape
    // mapping: this method predicts what that method will write, and nothing enforces that the two switches agree
    // beyond this comment.
    private static ATypeTag getVariantTypeTag(Variant variant, IcebergConverterContext parserContext)
            throws HyracksDataException {
        PhysicalType physicalType = variant.value().type();
        return switch (physicalType) {
            case NULL -> ATypeTag.NULL;
            case BOOLEAN_TRUE, BOOLEAN_FALSE -> ATypeTag.BOOLEAN;
            case INT8, INT16, INT32, INT64 -> ATypeTag.BIGINT;
            case FLOAT -> ATypeTag.FLOAT;
            case DOUBLE -> ATypeTag.DOUBLE;
            case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                ensureVariantDecimalToDoubleEnabled(physicalType, parserContext);
                yield ATypeTag.DOUBLE;
            }
            case STRING -> ATypeTag.STRING;
            case BINARY -> ATypeTag.BINARY;
            case UUID -> ATypeTag.UUID;
            case DATE -> parserContext.isDateAsInt() ? ATypeTag.BIGINT : ATypeTag.DATE;
            case TIME -> parserContext.isTimeAsInt() ? ATypeTag.BIGINT : ATypeTag.TIME;
            case TIMESTAMPTZ, TIMESTAMPNTZ, TIMESTAMPTZ_NANOS, TIMESTAMPNTZ_NANOS ->
                parserContext.isTimestampAsLong() ? ATypeTag.BIGINT : ATypeTag.DATETIME;
            case OBJECT -> ATypeTag.OBJECT;
            case ARRAY -> ATypeTag.ARRAY;
            default -> throw createVariantUnsupportedException(physicalType);
        };
    }

}
