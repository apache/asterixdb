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
package org.apache.hyracks.control.common.config;

import java.net.MalformedURLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import org.apache.commons.lang3.StringUtils;
import org.apache.hyracks.api.config.IOptionType;
import org.apache.hyracks.util.StorageUtil;
import org.apache.logging.log4j.Level;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntList;

public class OptionTypes {

    public static final IOptionType<Integer> INTEGER_BYTE_UNIT = new IntegerByteUnit();
    public static final IOptionType<Integer> POSITIVE_INTEGER_BYTE_UNIT = new IntegerByteUnit(1, Integer.MAX_VALUE);

    public static final IOptionType<Long> LONG_BYTE_UNIT = new LongByteUnit();
    public static final IOptionType<Long> POSITIVE_LONG_BYTE_UNIT = new LongByteUnit(1, Long.MAX_VALUE);

    public static final IOptionType<Short> SHORT = new IOptionType<Short>() {
        @Override
        public Short parse(String s) {
            int value = Integer.decode(s);
            return validateShort(value);
        }

        private Short validateShort(int value) {
            if (value > Short.MAX_VALUE || value < Short.MIN_VALUE) {
                throw new IllegalArgumentException("The given value " + value + " does not fit in a short");
            }
            return (short) value;
        }

        @Override
        public Short parse(JsonNode node) {
            if (node.isNull()) {
                return null;
            }
            return node.isTextual() ? parse(node.asText()) : validateShort((int) integralValue(node, Integer.class));
        }

        @Override
        public Class<Short> targetType() {
            return Short.class;
        }

        @Override
        public void serializeJSONFieldUnsafe(String fieldName, Object value, ObjectNode node) {
            node.put(fieldName, (short) value);
        }
    };

    public static final IOptionType<Integer> INTEGER = new IntegerOptionType();

    public static final IOptionType<Double> DOUBLE = new DoubleOptionType();

    public static final IOptionType<String> STRING = new IOptionType<>() {
        @Override
        public String parse(String s) {
            return s;
        }

        @Override
        public String parse(JsonNode node) {
            return node.isNull() ? null : node.asText();
        }

        @Override
        public Class<String> targetType() {
            return String.class;
        }

        @Override
        public void serializeJSONFieldUnsafe(String fieldName, Object value, ObjectNode node) {
            node.put(fieldName, (String) value);
        }
    };

    public static final IOptionType<Long> LONG = new LongOptionType();

    public static final IOptionType<Long> POSITIVE_LONG = new RangedLongOptionType(1, Long.MAX_VALUE);

    public static final IOptionType<Boolean> BOOLEAN = new IOptionType<Boolean>() {
        @Override
        public Boolean parse(String s) {
            // Boolean.parseBoolean would read any typo as false, silently disabling an option that defaults to true
            String value = s == null ? null : s.trim();
            if ("true".equalsIgnoreCase(value)) {
                return true;
            } else if ("false".equalsIgnoreCase(value)) {
                return false;
            }
            throw new IllegalArgumentException("boolean value must be true or false, but was " + s);
        }

        @Override
        public Boolean parse(JsonNode node) {
            if (node.isNull()) {
                return null;
            }
            if (node.isBoolean()) {
                return node.booleanValue();
            }
            if (node.isTextual()) {
                return parse(node.asText());
            }
            throw new IllegalArgumentException("boolean value must be true or false, but was " + node);
        }

        @Override
        public Class<Boolean> targetType() {
            return Boolean.class;
        }

        @Override
        public void serializeJSONFieldUnsafe(String fieldName, Object value, ObjectNode node) {
            node.put(fieldName, (boolean) value);
        }
    };

    public static final IOptionType<Level> LEVEL = new IOptionType<Level>() {
        @Override
        public Level parse(String s) {
            if (s == null) {
                throw new IllegalArgumentException("Logging level cannot be null");
            }
            final Level level = Level.getLevel(s);
            if (level == null) {
                throw new IllegalArgumentException("Unrecognized logging level: " + s);
            }
            return level;
        }

        @Override
        public Level parse(JsonNode node) {
            return node.isNull() ? null : parse(node.asText());
        }

        @Override
        public Class<Level> targetType() {
            return Level.class;
        }

        @Override
        public String serializeToJSONUnsafe(Object value) {
            return value == null ? null : ((Level) value).name();
        }

        @Override
        public String serializeToIni(Object value) {
            return ((Level) value).name();
        }

        @Override
        public void serializeJSONFieldUnsafe(String fieldName, Object value, ObjectNode node) {
            node.put(fieldName, serializeToJSONUnsafe(value));
        }
    };

    public static final IOptionType<String[]> STRING_ARRAY = new IOptionType<String[]>() {
        @Override
        public String[] parse(String s) {
            return s == null ? null : s.split("\\s*,\\s*");
        }

        @Override
        public String[] parse(JsonNode node) {
            if (node.isNull()) {
                return null;
            }
            List<String> strings = new ArrayList<>();
            if (node instanceof ArrayNode) {
                node.elements().forEachRemaining(n -> strings.add(n.asText()));
                return strings.toArray(new String[0]);
            } else {
                return parse(node.asText());
            }
        }

        @Override
        public Class<String[]> targetType() {
            return String[].class;
        }

        @Override
        public String serializeToIni(Object value) {
            return String.join(",", (String[]) value);
        }

        @Override
        public void serializeJSONFieldUnsafe(String fieldName, Object value, ObjectNode node) {
            if (value == null) {
                node.putNull(fieldName);
            } else {
                ArrayNode array = node.putArray(fieldName);
                Stream.of((String[]) value).forEachOrdered(array::add);
            }
        }
    };

    public static final IOptionType<int[]> INT_ARRAY = new IOptionType<>() {
        @Override
        public int[] parse(String s) {
            if (s == null) {
                return null;
            }
            return Stream.of(StringUtils.splitByWholeSeparator(s, ","))
                    .mapToInt(token -> Integer.parseInt(token.trim())).toArray();
        }

        @Override
        public int[] parse(JsonNode node) {
            if (node.isNull()) {
                return null;
            }
            IntList strings = new IntArrayList();
            if (node instanceof ArrayNode) {
                node.elements().forEachRemaining(n -> strings.add(
                        n.isTextual() ? Integer.parseInt(n.asText().trim()) : (int) integralValue(n, Integer.class)));
                return strings.toIntArray();
            } else {
                return parse(node.asText());
            }
        }

        @Override
        public Class<int[]> targetType() {
            return int[].class;
        }

        @Override
        public String serializeToIni(Object value) {
            return StringUtils.join((int[]) value, ',');
        }

        @Override
        public void serializeJSONFieldUnsafe(String fieldName, Object value, ObjectNode node) {
            if (value == null) {
                node.putNull(fieldName);
            } else {
                ArrayNode array = node.putArray(fieldName);
                IntStream.of((int[]) value).forEachOrdered(array::add);
            }
        }
    };

    public static final IOptionType<long[]> LONG_BYTE_UNIT_ARRAY = new IOptionType<>() {
        @Override
        public long[] parse(String s) {
            if (s == null) {
                return null;
            }
            return Stream.of(StringUtils.splitByWholeSeparator(s, ","))
                    .mapToLong(token -> StorageUtil.getByteValue(token.trim())).toArray();
        }

        @Override
        public long[] parse(JsonNode node) {
            if (node.isNull()) {
                return null;
            }
            if (node instanceof ArrayNode) {
                long[] result = new long[node.size()];
                int i = 0;
                for (JsonNode n : node) {
                    result[i++] = n.isTextual() ? StorageUtil.getByteValue(n.asText()) : integralValue(n, Long.class);
                }
                return result;
            } else {
                return parse(node.asText());
            }
        }

        @Override
        public Class<long[]> targetType() {
            return long[].class;
        }

        @Override
        public String serializeToIni(Object value) {
            return value == null ? null
                    : StringUtils.join(
                            Arrays.stream((long[]) value).mapToObj(StorageUtil::toHumanReadableSize).toArray(), ',');
        }

        @Override
        public void serializeJSONFieldUnsafe(String fieldName, Object value, ObjectNode node) {
            if (value == null) {
                node.putNull(fieldName);
            } else {
                ArrayNode array = node.putArray(fieldName);
                LongStream.of((long[]) value).forEachOrdered(array::add);
            }
        }
    };

    public static final IOptionType<java.net.URL> URL = new IOptionType<>() {
        @Override
        public java.net.URL parse(String s) {
            try {
                return s == null ? null : new java.net.URL(s);
            } catch (MalformedURLException e) {
                throw new IllegalArgumentException(e);
            }
        }

        @Override
        public java.net.URL parse(JsonNode node) {
            return node.isNull() ? null : parse(node.asText());
        }

        @Override
        public Class<java.net.URL> targetType() {
            return java.net.URL.class;
        }

        @Override
        public void serializeJSONFieldUnsafe(String fieldName, Object value, ObjectNode node) {
            node.put(fieldName, value == null ? null : String.valueOf(value));
        }
    };

    public static final IOptionType<Integer> NONNEGATIVE_INTEGER = getRangedIntegerType(0, Integer.MAX_VALUE);

    public static final IOptionType<Integer> POSITIVE_INTEGER = getRangedIntegerType(1, Integer.MAX_VALUE);

    static final Map<IOptionType, IOptionType> COLLECTION_TYPES = Collections.singletonMap(STRING_ARRAY, STRING);

    private OptionTypes() {
    }

    public static IOptionType<Integer> getRangedIntegerType(final int minValueInclusive, final int maxValueInclusive) {
        return new RangedIntegerOptionType(minValueInclusive, maxValueInclusive);
    }

    public static IOptionType<Integer> getPowerOfTwoIntegerType(final int minValueInclusive,
            final int maxValueInclusive) {
        return new PowerOfTwoIntegerOptionType(minValueInclusive, maxValueInclusive);
    }

    public static IOptionType<Double> getRangedDoubleType(final double minValueInclusive,
            final double maxValueInclusive) {
        return new RangedDoubleOptionType(minValueInclusive, maxValueInclusive);
    }

    public static IOptionType<Long> getRangedLongType(final long minValueInclusive, final long maxValueInclusive) {
        return new RangedLongOptionType(minValueInclusive, maxValueInclusive);
    }

    public static IOptionType<Integer> getRangedIntegerByteUnit(final int minValueInclusive,
            final int maxValueInclusive) {
        return new IntegerByteUnit(minValueInclusive, maxValueInclusive);
    }

    /**
     * Reads an integral JSON number exactly. Jackson's asInt()/asLong() would coerce text to 0, truncate
     * fractions and wrap values outside the target range, so a stored value could come back as something that
     * was never written.
     */
    private static long integralValue(JsonNode node, Class<? extends Number> target) {
        if (!node.isIntegralNumber()
                || (target == Integer.class ? !node.canConvertToInt() : !node.canConvertToLong())) {
            throw new IllegalArgumentException("expected an integral value fitting a "
                    + target.getSimpleName().toLowerCase() + ", but was " + node);
        }
        return node.longValue();
    }

    public static class IntegerOptionType implements IOptionType<Integer> {
        @Override
        public Integer parse(String s) {
            return Integer.parseInt(s);
        }

        @Override
        public Integer parse(JsonNode node) {
            if (node.isNull()) {
                return null;
            }
            return node.isTextual() ? parse(node.asText()) : (int) integralValue(node, Integer.class);
        }

        @Override
        public Class<Integer> targetType() {
            return Integer.class;
        }

        @Override
        public void serializeJSONFieldUnsafe(String fieldName, Object value, ObjectNode node) {
            node.put(fieldName, (int) value);
        }
    }

    private static class RangedIntegerOptionType extends IntegerOptionType {
        private final int minValue;
        private final int maxValue;

        RangedIntegerOptionType(int minValue, int maxValue) {
            this.minValue = minValue;
            this.maxValue = maxValue;
        }

        @Override
        public Integer parse(String value) {
            int intValue = super.parse(value);
            rangeCheck(intValue);
            return intValue;
        }

        @Override
        public Integer parse(JsonNode node) {
            Integer intValue = super.parse(node);
            if (intValue != null) {
                rangeCheck(intValue);
            }
            return intValue;
        }

        void rangeCheck(long intValue) {
            if (intValue < minValue || intValue > maxValue) {
                if (maxValue == Integer.MAX_VALUE) {
                    if (minValue == 0) {
                        throw new IllegalArgumentException("integer value must not be negative, but was " + intValue);
                    } else if (minValue == 1) {
                        throw new IllegalArgumentException(
                                "integer value must be greater than zero, but was " + intValue);
                    }
                }
                throw new IllegalArgumentException(
                        "integer value must be between " + minValue + "-" + maxValue + " (inclusive)");
            }
        }
    }

    private static class PowerOfTwoIntegerOptionType extends RangedIntegerOptionType {

        PowerOfTwoIntegerOptionType(int minValue, int maxValue) {
            super(minValue, maxValue);
        }

        @Override
        void rangeCheck(long intValue) {
            super.rangeCheck(intValue);
            if (Long.bitCount(intValue) != 1) {
                throw new IllegalArgumentException("integer value must be a power of two, but was " + intValue);
            }
        }
    }

    private static class IntegerByteUnit extends RangedIntegerOptionType {

        IntegerByteUnit() {
            this(Integer.MIN_VALUE, Integer.MAX_VALUE);
        }

        IntegerByteUnit(int minValue, int maxValue) {
            super(minValue, maxValue);
        }

        @Override
        public Integer parse(String s) {
            if (s == null) {
                return null;
            }
            long result = StorageUtil.getByteValue(s);
            rangeCheck(result);
            return (int) result;
        }

        @Override
        public Integer parse(JsonNode node) {
            // TODO: we accept human readable sizes from json- why not emit human readable sizes?
            return node.isNull() ? null : parse(node.asText());
        }

        @Override
        public String serializeToHumanReadable(Object value) {
            return value + " (" + StorageUtil.toHumanReadableSize((int) value) + ")";
        }
    }

    private static class RangedLongOptionType extends LongOptionType {
        private final long minValue;
        private final long maxValue;

        RangedLongOptionType(long minValue, long maxValue) {
            this.minValue = minValue;
            this.maxValue = maxValue;
        }

        @Override
        public Long parse(String value) {
            long longValue = super.parse(value);
            rangeCheck(longValue);
            return longValue;
        }

        @Override
        public Long parse(JsonNode node) {
            Long longValue = super.parse(node);
            if (longValue != null) {
                rangeCheck(longValue);
            }
            return longValue;
        }

        void rangeCheck(long longValue) {
            if (longValue < minValue || longValue > maxValue) {
                if (maxValue == Long.MAX_VALUE) {
                    if (minValue == 0) {
                        throw new IllegalArgumentException("long value must not be negative, but was " + longValue);
                    } else if (minValue == 1) {
                        throw new IllegalArgumentException(
                                "long value must be greater than zero, but was " + longValue);
                    }
                }
                throw new IllegalArgumentException(
                        "long value must be between " + minValue + "-" + maxValue + " (inclusive)");
            }
        }
    }

    private static class LongByteUnit extends RangedLongOptionType {

        LongByteUnit() {
            this(Long.MIN_VALUE, Long.MAX_VALUE);
        }

        LongByteUnit(long minValue, long maxValue) {
            super(minValue, maxValue);
        }

        @Override
        public Long parse(String s) {
            if (s == null) {
                return null;
            }
            long result = StorageUtil.getByteValue(s);
            rangeCheck(result);
            return result;
        }

        @Override
        public Long parse(JsonNode node) {
            // TODO: we accept human readable sizes from json- why not emit human readable sizes?
            return node.isNull() ? null : parse(node.asText());
        }

        @Override
        public String serializeToHumanReadable(Object value) {
            return value + " (" + StorageUtil.toHumanReadableSize((long) value) + ")";
        }
    }

    private static class LongOptionType implements IOptionType<Long> {
        @Override
        public Long parse(String s) {
            return Long.parseLong(s);
        }

        @Override
        public Long parse(JsonNode node) {
            if (node.isNull()) {
                return null;
            }
            return node.isTextual() ? parse(node.asText()) : integralValue(node, Long.class);
        }

        @Override
        public Class<Long> targetType() {
            return Long.class;
        }

        @Override
        public void serializeJSONFieldUnsafe(String fieldName, Object value, ObjectNode node) {
            node.put(fieldName, (long) value);
        }
    }

    private static class DoubleOptionType implements IOptionType<Double> {
        @Override
        public Double parse(String s) {
            return requireFinite(Double.parseDouble(s));
        }

        @Override
        public Double parse(JsonNode node) {
            if (node.isNull()) {
                return null;
            }
            if (node.isTextual()) {
                return parse(node.asText());
            }
            if (!node.isNumber()) {
                throw new IllegalArgumentException("expected a numeric value, but was " + node);
            }
            return requireFinite(node.doubleValue());
        }

        private static double requireFinite(double value) {
            if (!Double.isFinite(value)) {
                throw new IllegalArgumentException("double value must be finite, but was " + value);
            }
            return value;
        }

        @Override
        public Class<Double> targetType() {
            return Double.class;
        }

        @Override
        public void serializeJSONFieldUnsafe(String fieldName, Object value, ObjectNode node) {
            node.put(fieldName, (double) value);
        }
    }

    private static class RangedDoubleOptionType extends DoubleOptionType {
        private final double minValue;
        private final double maxValue;

        RangedDoubleOptionType(double minValue, double maxValue) {
            this.minValue = minValue;
            this.maxValue = maxValue;
        }

        @Override
        public Double parse(String value) {
            double doubleValue = super.parse(value);
            rangeCheck(doubleValue);
            return doubleValue;
        }

        @Override
        public Double parse(JsonNode node) {
            Double doubleValue = super.parse(node);
            if (doubleValue != null) {
                rangeCheck(doubleValue);
            }
            return doubleValue;
        }

        void rangeCheck(double doubleValue) {
            if (Double.isNaN(doubleValue)) {
                throw new IllegalArgumentException("double value cannot be NaN");
            }
            if (doubleValue < minValue || doubleValue > maxValue) {
                if (maxValue == Double.MAX_VALUE) {
                    if (minValue == 0.0) {
                        throw new IllegalArgumentException("double value must not be negative, but was " + doubleValue);
                    } else if (minValue == Double.MIN_VALUE) {
                        throw new IllegalArgumentException(
                                "double value must be greater than " + Double.MIN_VALUE + ", but was " + doubleValue);
                    }
                }
                throw new IllegalArgumentException("double value must be between " + minValue + "-" + maxValue
                        + " (inclusive), but was " + doubleValue);
            }
        }
    }

    public static final IOptionType<Long> getRangedLongByteUnit(long min, long max) {
        return new LongByteUnit(min, max);
    }
}
