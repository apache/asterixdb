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

import static org.apache.asterix.external.input.filter.IcebergTableFilterEvaluatorFactory.AMBIGUOUS;
import static org.apache.asterix.external.input.filter.IcebergTableFilterEvaluatorFactory.DATE;
import static org.apache.asterix.external.input.filter.IcebergTableFilterEvaluatorFactory.DATETIME;
import static org.apache.asterix.external.input.filter.IcebergTableFilterEvaluatorFactory.OTHER;
import static org.apache.asterix.external.input.filter.IcebergTableFilterEvaluatorFactory.TIME;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.LongPredicate;

import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Types;
import org.junit.Assert;
import org.junit.Test;

/**
 * Checks {@link TemporalAsNumberPredicateRewriter} against a model of the engine, value by value. Iceberg's own
 * {@link Evaluator} applies the rewritten predicate to one stored value, which is what file and row-group skipping
 * decide for a file or row group holding only that value. Two properties are checked:
 * <ul>
 * <li>no stored value the engine matches is rejected, which is what keeps the answer correct;</li>
 * <li>a comparison converted rather than given up accepts exactly the values the engine matches, which is what lets
 * it keep pruning and stay correct under {@code NOT}.</li>
 * </ul>
 */
public class TemporalAsNumberPredicateRewriterTest {

    private static final Schema SCHEMA = new Schema(Types.NestedField.optional(1, "t", Types.TimeType.get()),
            Types.NestedField.optional(2, "tsnn", Types.TimestampNanoType.withoutZone()),
            Types.NestedField.optional(3, "tsnz", Types.TimestampNanoType.withZone()),
            Types.NestedField.optional(4, "ts", Types.TimestampType.withZone()),
            Types.NestedField.optional(5, "d", Types.DateType.get()),
            Types.NestedField.optional(6, "l", Types.LongType.get()),
            Types.NestedField.optional(7, "s", Types.StringType.get()));

    /** Stored microseconds of a day: around every millisecond edge, and the day's ends. */
    private static final long[] TIME_MICROS =
            { 0, 1, 999, 1000, 1001, 1999, 2000, 999_999, 1_000_000, 1_000_999, 1_001_000, 1_800_000_000,
                    3_599_999_999L, 3_600_000_000L, 86_399_998_999L, 86_399_999_000L, 86_399_999_999L };
    /** Milliseconds compared with a time read as a number, including ones no stored time reaches. */
    private static final long[] TIME_LITERALS = { -1, 0, 1, 2, 999, 1000, 1001, 1_800_000, 3_600_000, 86_399_998,
            86_399_999, 86_400_000, Long.MAX_VALUE, Long.MIN_VALUE };
    /** Stored nanoseconds: around every microsecond edge, before and after 1970, and at the long bounds. */
    private static final long[] NANOS = { Long.MIN_VALUE, -1_000_000_000_001L, -1001, -1000, -999, -1, 0, 1, 999, 1000,
            1001, 4999, 5000, 5001, 5_000_000, 1_000_000_001, 1_773_565_200_123_456_789L, Long.MAX_VALUE };

    private enum Op {
        EQ,
        NOT_EQ,
        LT,
        LT_EQ,
        GT,
        GT_EQ
    }

    private static Expression comparison(Op op, String name, Object literal) {
        switch (op) {
            case EQ:
                return Expressions.equal(name, literal);
            case NOT_EQ:
                return Expressions.notEqual(name, literal);
            case LT:
                return Expressions.lessThan(name, literal);
            case LT_EQ:
                return Expressions.lessThanOrEqual(name, literal);
            case GT:
                return Expressions.greaterThan(name, literal);
            default:
                return Expressions.greaterThanOrEqual(name, literal);
        }
    }

    private static boolean compare(Op op, long value, long literal) {
        int c = Long.compare(value, literal);
        switch (op) {
            case EQ:
                return c == 0;
            case NOT_EQ:
                return c != 0;
            case LT:
                return c < 0;
            case LT_EQ:
                return c <= 0;
            case GT:
                return c > 0;
            default:
                return c >= 0;
        }
    }

    /**
     * The engine on values it cannot compare with the literal: {@code =} is false, {@code !=} true, the orderings
     * null. Returned as whether the row is selected, and under a NOT, whether the negation selects it (NOT null is
     * null, so not selected either way).
     */
    private static boolean incomparable(Op op, boolean negated) {
        switch (op) {
            case EQ:
                return negated;
            case NOT_EQ:
                return !negated;
            default:
                return false;
        }
    }

    private static Expression rewrite(Expression pushed, String column, String kind, boolean dateAsInt,
            boolean timeAsInt, boolean timestampAsLong) {
        Map<String, String> kinds = kind == null ? Map.of() : Map.of(column, kind);
        return TemporalAsNumberPredicateRewriter.rewrite(pushed, SCHEMA, kinds, dateAsInt, timeAsInt, timestampAsLong);
    }

    private static boolean accepts(Expression expression, String column, long stored) {
        Object[] values = new Object[SCHEMA.columns().size()];
        values[SCHEMA.findField(column).fieldId() - 1] = column.equals("s") ? String.valueOf(stored) : stored;
        return new Evaluator(SCHEMA.asStruct(), expression, true).eval(new Row(values));
    }

    /**
     * Applies {@code rewritten} to every stored value and compares it with the engine: a value the engine selects is
     * never rejected, and when {@code exact}, no value the engine rejects is accepted either.
     */
    private static void check(String what, Expression rewritten, String column, long[] stored, LongPredicate engine,
            boolean exact, List<String> failures) {
        for (long v : stored) {
            boolean selected = engine.test(v);
            boolean accepted = accepts(rewritten, column, v);
            if (selected && !accepted) {
                failures.add(what + ": loses stored " + v + " (pushed " + rewritten + ")");
            } else if (exact && accepted != selected) {
                failures.add(what + ": not exact at stored " + v + " (pushed " + rewritten + ")");
            }
        }
    }

    /**
     * time-to-int returns floor(us / 1000) ms. Every operator against every millisecond literal, plain and under one
     * and two NOTs, is exact: no stored time the engine matches is rejected, and none it rejects is accepted.
     */
    @Test
    public void timeAsIntIsComparedInMilliseconds() {
        List<String> failures = new ArrayList<>();
        for (Op op : Op.values()) {
            for (long literal : TIME_LITERALS) {
                boolean overflows = literal == Long.MAX_VALUE || literal == Long.MIN_VALUE;
                Expression pushed = comparison(op, "t", literal);
                LongPredicate engine = v -> compare(op, Math.floorDiv(v, 1000L), literal);
                check("t " + op + " " + literal, rewrite(pushed, "t", OTHER, false, true, false), "t", TIME_MICROS,
                        engine, !overflows, failures);
                check("NOT(t " + op + " " + literal + ")",
                        rewrite(Expressions.not(pushed), "t", OTHER, false, true, false), "t", TIME_MICROS,
                        v -> !engine.test(v), !overflows, failures);
                check("NOT(NOT(t " + op + " " + literal + "))",
                        rewrite(Expressions.not(Expressions.not(pushed)), "t", OTHER, false, true, false), "t",
                        TIME_MICROS, engine, !overflows, failures);
            }
        }
        Assert.assertTrue(String.join("\n", failures), failures.isEmpty());
    }

    /** An int literal is converted like a long one: Iceberg cannot convert an int to a time at all. */
    @Test
    public void intLiteralOnTimeIsConverted() {
        Expression rewritten = rewrite(Expressions.equal("t", 1000), "t", OTHER, false, true, false);
        Assert.assertEquals(Expressions
                .and(Expressions.greaterThanOrEqual("t", 1_000_000L), Expressions.lessThan("t", 1_001_000L)).toString(),
                rewritten.toString());
    }

    /**
     * timestamp-to-long returns a timestamp_ns as its stored nanoseconds. Every operator against every nanosecond
     * literal, with and without a zone, plain and under NOT, is exact.
     */
    @Test
    public void timestampNanoAsLongIsComparedInNanoseconds() {
        List<String> failures = new ArrayList<>();
        for (String column : new String[] { "tsnn", "tsnz" }) {
            for (Op op : Op.values()) {
                for (long literal : NANOS) {
                    Expression pushed = comparison(op, column, literal);
                    LongPredicate engine = v -> compare(op, v, literal);
                    check(column + " " + op + " " + literal, rewrite(pushed, column, OTHER, false, false, true), column,
                            NANOS, engine, true, failures);
                    check("NOT(" + column + " " + op + " " + literal + ")",
                            rewrite(Expressions.not(pushed), column, OTHER, false, false, true), column, NANOS,
                            v -> !engine.test(v), true, failures);
                }
            }
        }
        Assert.assertTrue(String.join("\n", failures), failures.isEmpty());
    }

    /**
     * A temporal literal against a column read as a number, a number against a column read as a temporal type, and
     * a string against either, are incomparable to the engine: != and NOT(=) select every row, so nothing may be
     * skipped for them. Checked under every operator and under NOT, for every combination of options.
     */
    @Test
    public void incomparableComparisonsSkipNothing() {
        List<String> failures = new ArrayList<>();
        // column, its stored values, literal kind, literal, options (dateAsInt, timeAsInt, timestampAsLong)
        Object[][] cases = { { "t", TIME_MICROS, TIME, 1000L, false, true, false },
                { "t", TIME_MICROS, DATETIME, 1000L, false, true, false },
                { "t", TIME_MICROS, OTHER, 1000L, false, false, false },
                { "t", TIME_MICROS, OTHER, "00:00:00.001", false, false, false },
                { "t", TIME_MICROS, OTHER, "00:00:00.001", false, true, false },
                { "tsnn", NANOS, DATETIME, 0L, false, false, true },
                { "tsnz", NANOS, DATETIME, 0L, false, false, true }, { "tsnn", NANOS, OTHER, 5L, false, false, false },
                { "ts", NANOS, DATETIME, 0L, false, false, true }, { "ts", NANOS, OTHER, 0L, false, false, false },
                { "ts", NANOS, DATE, 0, false, false, false }, { "d", NANOS, DATE, 0, true, false, false },
                { "d", NANOS, OTHER, 0L, false, false, false }, { "d", NANOS, DATETIME, 0L, true, true, true },
                // a temporal literal, a string or a boolean against a column that is not temporal
                { "l", NANOS, TIME, 11000L, false, false, false },
                { "l", NANOS, DATETIME, 11000L, false, false, false }, { "l", NANOS, DATE, 0, false, false, false },
                { "l", NANOS, OTHER, "11000", false, false, false }, { "l", NANOS, OTHER, true, true, true, true },
                { "s", NANOS, TIME, 1000L, false, false, false }, { "s", NANOS, DATETIME, 0L, true, true, true },
                { "s", NANOS, OTHER, 5L, false, false, false } };
        for (Object[] c : cases) {
            String column = (String) c[0];
            long[] stored = column.equals("d") ? new long[] { -1, 0, 1 } : (long[]) c[1];
            for (Op op : Op.values()) {
                Expression pushed = comparison(op, column, c[3]);
                String what = column + " " + op + " " + c[3] + " (" + c[2] + ", " + c[4] + c[5] + c[6] + ")";
                check(what, rewrite(pushed, column, (String) c[2], (Boolean) c[4], (Boolean) c[5], (Boolean) c[6]),
                        column, stored, v -> incomparable(op, false), false, failures);
                check("NOT " + what, rewrite(Expressions.not(pushed), column, (String) c[2], (Boolean) c[4],
                        (Boolean) c[5], (Boolean) c[6]), column, stored, v -> incomparable(op, true), false, failures);
            }
        }
        Assert.assertTrue(String.join("\n", failures), failures.isEmpty());
    }

    /** The builder widens a temporal != into a disjunction, so a NOT over a given-up predicate must go whole. */
    @Test
    public void widenedTemporalNotEqualIsGivenUp() {
        Expression widened =
                Expressions.or(Expressions.lessThan("t", 1000L), Expressions.greaterThanOrEqual("t", 2000L));
        Assert.assertEquals(Expressions.alwaysTrue(), rewrite(widened, "t", TIME, false, true, false));
        Expression widenedEq =
                Expressions.and(Expressions.greaterThanOrEqual("t", 1000L), Expressions.lessThan("t", 2000L));
        Assert.assertEquals(Expressions.alwaysTrue(),
                rewrite(Expressions.not(widenedEq), "t", TIME, false, true, false));
    }

    /** What cannot be converted exactly is given up, and nothing else in the filter is lost with it. */
    @Test
    public void unconvertibleLiteralsAreGivenUp() {
        // a fractional number on a column read as a number
        Assert.assertEquals(Expressions.alwaysTrue(),
                rewrite(Expressions.lessThan("t", 1000.5), "t", OTHER, false, true, false));
        Assert.assertEquals(Expressions.alwaysTrue(),
                rewrite(Expressions.equal("tsnn", 5000.0), "tsnn", OTHER, false, false, true));
        Assert.assertEquals(Expressions.alwaysTrue(),
                rewrite(Expressions.equal("d", 0.5), "d", OTHER, true, false, false));
        // a name compared with literals of more than one kind
        Assert.assertEquals(Expressions.alwaysTrue(),
                rewrite(Expressions.equal("t", 1000L), "t", AMBIGUOUS, false, true, false));
        // no record of the literal's kind, on a column read as a number
        Assert.assertEquals(Expressions.alwaysTrue(),
                rewrite(Expressions.equal("t", 1000L), "t", null, false, true, false));
        // one given-up conjunct leaves the other
        Expression both = Expressions.and(Expressions.lessThan("t", 1000.5), Expressions.isNull("d"));
        Assert.assertEquals(Expressions.isNull("d").toString(),
                rewrite(both, "t", OTHER, false, true, false).toString());
    }

    /** What already compares in the engine's unit is left exactly as pushed. */
    @Test
    public void comparisonsAlreadyInTheEngineUnitAreUnchanged() {
        // date-to-int: days on both sides; timestamp-to-long on microseconds: microseconds on both sides
        Expression days = Expressions.lessThan("d", 18271);
        Assert.assertSame(days, rewrite(days, "d", OTHER, true, false, false));
        Expression micros = Expressions.greaterThan("ts", 5L);
        Assert.assertSame(micros, rewrite(micros, "ts", OTHER, false, false, true));
        // no options: a temporal literal on a temporal column, which the builder already widened
        Expression datetime = Expressions.greaterThanOrEqual("ts", 1000L);
        Assert.assertSame(datetime, rewrite(datetime, "ts", DATETIME, false, false, false));
        Expression time = Expressions.lessThan("t", 1000L);
        Assert.assertSame(time, rewrite(time, "t", TIME, false, false, false));
        // and with no record of the kind, as the factory had before kinds were recorded
        Assert.assertSame(time, rewrite(time, "t", null, false, false, false));
        // a column that is not temporal, and a predicate without a literal
        Expression isNull = Expressions.isNull("t");
        Assert.assertSame(isNull, rewrite(isNull, "t", OTHER, false, true, false));
    }

    private static final class Row implements StructLike {
        private final Object[] values;

        Row(Object[] values) {
            this.values = values;
        }

        @Override
        public int size() {
            return values.length;
        }

        @Override
        public <T> T get(int pos, Class<T> javaClass) {
            return javaClass.cast(values[pos]);
        }

        @Override
        public <T> void set(int pos, T value) {
            values[pos] = value;
        }
    }
}
