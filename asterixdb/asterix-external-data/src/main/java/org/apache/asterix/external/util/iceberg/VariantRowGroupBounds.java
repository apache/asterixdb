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
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.iceberg.Schema;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.variants.VariantValue;
import org.apache.iceberg.variants.Variants;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DateLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;

/**
 * Bounds of a shredded {@code VARIANT} sub-field within one Parquet row group, read from the column-chunk statistics
 * of its {@code typed_value} column, so {@link VariantBoundsEvaluator} can skip row groups the same way it skips files.
 * <p>
 * Iceberg cannot do this itself: its {@code ParquetMetricsRowGroupFilter} answers "might match" for every extract
 * term (1.12.0), and our planner removes the extract terms from the filter Iceberg sees anyway. A native column's
 * row groups are skipped by that filter, so without this a {@code VARIANT} read of the same data reads every row group
 * of each file it keeps.
 * <p>
 * <b>Safety model</b>, as for the manifest bounds: a bound is returned only when it is known to enclose every value of
 * the sub-field in the row group that a predicate on it could match, and {@code null} (keep the row group) otherwise.
 * <ul>
 * <li>A row whose sub-field does not have the shredded type stores it in the sub-field's own {@code value} column,
 * and the {@code typed_value} statistics do not see it. The manifest has no bounds in that case; here the same
 * guarantee is checked directly: the {@code value} column chunk must hold only nulls. A {@code VARIANT} null is
 * stored there too, so a row group holding one is kept.</li>
 * <li>A row where an ancestor of the sub-field is not an object, or is absent, has no value for the sub-field, so no
 * comparison on it can match. The shredding spec also forbids a shredded field from appearing in its parent's
 * residual {@code value}, so no other column can hold the sub-field.</li>
 * <li>Only physical types whose Parquet statistics order matches the order the evaluator compares in are converted:
 * signed integers, dates, decimals, {@code TIME} and {@code TIMESTAMP} in micro- or nanoseconds, floating point,
 * booleans, and strings (UTF-8 byte order, which is code-point order). Anything else returns no bound.</li>
 * </ul>
 * One instance serves one data file: the location of each sub-field's columns is resolved once and reused for every
 * row group.
 */
public final class VariantRowGroupBounds {

    private static final String TYPED_VALUE = "typed_value";
    private static final String VALUE = "value";
    private static final Leaf ABSENT = new Leaf(null, null, null);

    private final MessageType fileSchema;
    private final Map<Integer, Integer> parents;
    private final Map<String, Leaf> leaves = new HashMap<>();

    /**
     * @param schema     the Iceberg schema the evaluator resolves columns in; only its field ids are used
     * @param fileSchema the data file's Parquet schema, which must carry the table's field ids: a file written
     *                   without them must not be given here, since positional fallback ids could name another column
     */
    public VariantRowGroupBounds(Schema schema, MessageType fileSchema) {
        this.fileSchema = fileSchema;
        this.parents = TypeUtil.indexParents(schema.asStruct());
    }

    /** @return the bounds of every sub-field within {@code rowGroup} */
    public VariantBoundsEvaluator.Bounds of(BlockMetaData rowGroup) {
        return new RowGroup(rowGroup);
    }

    private final class RowGroup implements VariantBoundsEvaluator.Bounds {
        private final BlockMetaData rowGroup;
        private Map<ColumnPath, ColumnChunkMetaData> chunks;

        private RowGroup(BlockMetaData rowGroup) {
            this.rowGroup = rowGroup;
        }

        @Override
        public VariantValue lower(NestedField column, String dotPath, String boundKey) {
            Statistics<?> stats = typedStatistics(column, dotPath);
            return stats == null ? null : toVariant(leaf(column, dotPath).type, stats.genericGetMin());
        }

        @Override
        public VariantValue upper(NestedField column, String dotPath, String boundKey) {
            Statistics<?> stats = typedStatistics(column, dotPath);
            return stats == null ? null : toVariant(leaf(column, dotPath).type, stats.genericGetMax());
        }

        /**
         * @return the statistics of the sub-field's {@code typed_value} column in this row group, or {@code null}
         *         when they cannot be trusted to bound every value of the sub-field
         */
        private Statistics<?> typedStatistics(NestedField column, String dotPath) {
            Leaf leaf = leaf(column, dotPath);
            if (leaf == ABSENT) {
                return null;
            }
            ColumnChunkMetaData typed = chunk(leaf.typed);
            if (typed == null || typed.getValueCount() != rowGroup.getRowCount()) {
                return null; // absent, or repeated: one value per row is what the checks below rely on
            }
            Statistics<?> stats = typed.getStatistics();
            if (stats == null || stats.isEmpty() || !stats.hasNonNullValue()) {
                return null;
            }
            if (leaf.value != null) {
                // A value of another type, or a VARIANT null, is stored here instead of in typed_value. The typed
                // statistics bound only what is not here, so they hold for the sub-field only when this is all null.
                ColumnChunkMetaData value = chunk(leaf.value);
                if (value == null) {
                    return null;
                }
                Statistics<?> valueStats = value.getStatistics();
                if (valueStats == null || !valueStats.isNumNullsSet()
                        || valueStats.getNumNulls() != value.getValueCount()
                        || value.getValueCount() != rowGroup.getRowCount()) {
                    return null;
                }
            }
            return stats;
        }

        private ColumnChunkMetaData chunk(ColumnPath path) {
            if (chunks == null) {
                chunks = new HashMap<>();
                for (ColumnChunkMetaData chunk : rowGroup.getColumns()) {
                    chunks.put(chunk.getPath(), chunk);
                }
            }
            return chunks.get(path);
        }
    }

    private Leaf leaf(NestedField column, String dotPath) {
        return leaves.computeIfAbsent(column.fieldId() + "\u0000" + dotPath, k -> resolve(column, dotPath));
    }

    /**
     * Finds the sub-field's {@code typed_value} and {@code value} columns in this file: the variant column by field id
     * (through any enclosing structs), then {@code typed_value.<name>} for each path segment.
     */
    private Leaf resolve(NestedField column, String dotPath) {
        if (dotPath == null || !dotPath.startsWith("$.")) {
            return ABSENT;
        }
        Deque<Integer> ids = new ArrayDeque<>();
        Integer id = column.fieldId();
        while (id != null) {
            ids.addFirst(id);
            id = parents.get(id);
        }
        List<String> names = new ArrayList<>();
        GroupType group = fileSchema;
        for (int fieldId : ids) {
            Type child = childWithId(group, fieldId);
            if (child == null || child.isPrimitive() || child.isRepetition(Type.Repetition.REPEATED)) {
                return ABSENT;
            }
            names.add(child.getName());
            group = child.asGroupType();
        }
        for (String segment : VariantPredicateRewriter.splitPath(dotPath.substring(1))) {
            GroupType typed = childGroup(group, TYPED_VALUE);
            GroupType field = typed == null ? null : childGroup(typed, segment);
            if (field == null) {
                return ABSENT; // not shredded as an object down to here, in this file
            }
            names.add(TYPED_VALUE);
            names.add(segment);
            group = field;
        }
        if (!group.containsField(TYPED_VALUE) || !group.getType(TYPED_VALUE).isPrimitive()) {
            return ABSENT; // not shredded, or shredded as an object or array: no scalar statistics
        }
        PrimitiveType type = group.getType(TYPED_VALUE).asPrimitiveType();
        ColumnPath typedPath = path(names, TYPED_VALUE);
        ColumnPath valuePath = null;
        if (group.containsField(VALUE)) {
            if (!group.getType(VALUE).isPrimitive()) {
                return ABSENT;
            }
            valuePath = path(names, VALUE);
        }
        return new Leaf(typedPath, valuePath, type);
    }

    private static GroupType childGroup(GroupType group, String name) {
        if (!group.containsField(name)) {
            return null;
        }
        Type child = group.getType(name);
        return child.isPrimitive() || child.isRepetition(Type.Repetition.REPEATED) ? null : child.asGroupType();
    }

    private static Type childWithId(GroupType group, int fieldId) {
        for (Type child : group.getFields()) {
            if (child.getId() != null && child.getId().intValue() == fieldId) {
                return child;
            }
        }
        return null;
    }

    private static ColumnPath path(List<String> names, String last) {
        String[] parts = names.toArray(new String[names.size() + 1]);
        parts[names.size()] = last;
        return ColumnPath.get(parts);
    }

    /**
     * Converts a statistics value of a shredded {@code typed_value} column into the {@code VARIANT} value it shreds,
     * per the Parquet variant shredding spec's type table, or {@code null} for a type whose statistics order is not
     * the order the evaluator compares in.
     */
    static VariantValue toVariant(PrimitiveType type, Object value) {
        if (type == null || value == null) {
            return null;
        }
        LogicalTypeAnnotation annotation = type.getLogicalTypeAnnotation();
        switch (type.getPrimitiveTypeName()) {
            case BOOLEAN:
                return annotation == null ? Variants.of((Boolean) value) : null;
            case INT32:
                return int32(annotation, (Integer) value);
            case INT64:
                return int64(annotation, (Long) value);
            case FLOAT:
                return annotation == null ? Variants.of((Float) value) : null;
            case DOUBLE:
                return annotation == null ? Variants.of((Double) value) : null;
            case BINARY:
                if (annotation instanceof StringLogicalTypeAnnotation) {
                    return utf8((Binary) value);
                }
                // Iceberg's writer shreds a 16-byte decimal as BINARY; Parquet orders it as a signed integer
                return binaryDecimal(annotation, (Binary) value);
            case FIXED_LEN_BYTE_ARRAY:
                return binaryDecimal(annotation, (Binary) value);
            default:
                return null;
        }
    }

    /**
     * Decodes a string bound strictly. A lenient decode turns a bound cut inside a character into U+FFFD, which sorts
     * above nearly every character, so a truncated minimum could end up above the true minimum. A writer that truncates
     * does so on a character boundary (parquet-java does); a bound that is not valid UTF-8 comes from a foreign writer
     * and is not trusted.
     */
    private static VariantValue utf8(Binary value) {
        try {
            return Variants.of(StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(value.getBytes()))
                    .toString());
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    private static VariantValue binaryDecimal(LogicalTypeAnnotation annotation, Binary value) {
        if (annotation instanceof DecimalLogicalTypeAnnotation) {
            return Variants.of(new BigDecimal(new BigInteger(value.getBytes()),
                    ((DecimalLogicalTypeAnnotation) annotation).getScale()));
        }
        return null;
    }

    private static VariantValue int32(LogicalTypeAnnotation annotation, int value) {
        if (annotation == null) {
            return Variants.of(value);
        }
        if (annotation instanceof IntLogicalTypeAnnotation) {
            IntLogicalTypeAnnotation intType = (IntLogicalTypeAnnotation) annotation;
            if (!intType.isSigned()) {
                return null; // unsigned statistics are in unsigned order
            }
            switch (intType.getBitWidth()) {
                case 8:
                    return Variants.of((byte) value);
                case 16:
                    return Variants.of((short) value);
                case 32:
                    return Variants.of(value);
                default:
                    return null;
            }
        }
        if (annotation instanceof DateLogicalTypeAnnotation) {
            return Variants.ofDate(value);
        }
        if (annotation instanceof DecimalLogicalTypeAnnotation) {
            return Variants.of(BigDecimal.valueOf(value, ((DecimalLogicalTypeAnnotation) annotation).getScale()));
        }
        return null;
    }

    private static VariantValue int64(LogicalTypeAnnotation annotation, long value) {
        if (annotation == null) {
            return Variants.of(value);
        }
        if (annotation instanceof IntLogicalTypeAnnotation) {
            IntLogicalTypeAnnotation intType = (IntLogicalTypeAnnotation) annotation;
            return intType.isSigned() && intType.getBitWidth() == 64 ? Variants.of(value) : null;
        }
        if (annotation instanceof DecimalLogicalTypeAnnotation) {
            return Variants.of(BigDecimal.valueOf(value, ((DecimalLogicalTypeAnnotation) annotation).getScale()));
        }
        if (annotation instanceof TimeLogicalTypeAnnotation) {
            return ((TimeLogicalTypeAnnotation) annotation).getUnit() == TimeUnit.MICROS ? Variants.ofTime(value)
                    : null;
        }
        if (annotation instanceof TimestampLogicalTypeAnnotation) {
            TimestampLogicalTypeAnnotation timestamp = (TimestampLogicalTypeAnnotation) annotation;
            boolean zoned = timestamp.isAdjustedToUTC();
            switch (timestamp.getUnit()) {
                case MICROS:
                    return zoned ? Variants.ofTimestamptz(value) : Variants.ofTimestampntz(value);
                case NANOS:
                    return zoned ? Variants.ofTimestamptzNanos(value) : Variants.ofTimestampntzNanos(value);
                default:
                    return null;
            }
        }
        return null;
    }

    /** A sub-field's columns in one file; {@link #ABSENT} when it is not shredded as a scalar there. */
    private static final class Leaf {
        private final ColumnPath typed;
        private final ColumnPath value;
        private final PrimitiveType type;

        private Leaf(ColumnPath typed, ColumnPath value, PrimitiveType type) {
            this.typed = typed;
            this.value = value;
            this.type = type;
        }
    }
}
