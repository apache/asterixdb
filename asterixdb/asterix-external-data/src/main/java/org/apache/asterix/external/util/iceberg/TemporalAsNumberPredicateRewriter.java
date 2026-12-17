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

import java.util.Map;

import org.apache.asterix.external.input.filter.IcebergTableFilterEvaluatorFactory;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.NamedReference;
import org.apache.iceberg.expressions.Not;
import org.apache.iceberg.expressions.Or;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;

/**
 * Puts a pushed comparison on a {@code date}, {@code time} or timestamp column into the unit Iceberg reads it in, or
 * gives it up when the engine and Iceberg would not be comparing the same thing.
 * <p>
 * The options {@code date-to-int}, {@code time-to-int} and {@code timestamp-to-long} make the parser return such a
 * column as a plain number, so a query compares it with a plain number, which the filter builder pushes unchanged.
 * Binding then reads that number in the column's own unit, which is not always the unit the parser returned:
 * <ul>
 * <li>{@code time-to-int} returns <b>milliseconds</b>, while Iceberg reads a number on a {@code time} column as
 * microseconds. {@code WHERE t = 1000} asks for 00:00:01, and Iceberg looks for 00:00:00.001 instead, skipping every
 * file and row group that holds 00:00:01. The literal is multiplied by 1000 and the comparison widened to the whole
 * millisecond, since the parser floors microseconds to milliseconds: {@code t = 1000} becomes
 * {@code 1000000 <= t < 1001000}.</li>
 * <li>{@code timestamp-to-long} returns a {@code timestamp_ns} column in <b>nanoseconds</b>, while Iceberg reads a
 * number on it as microseconds and multiplies by 1000. {@code WHERE tsn > 5000} becomes {@code tsn > 5000000}, and a
 * file whose values all lie between the two is skipped. The literal is pushed as the exact instant it names, written
 * as an ISO timestamp with nanoseconds, which binding parses at nanosecond precision.</li>
 * <li>{@code date-to-int} returns days, and microsecond timestamps under {@code timestamp-to-long} return
 * microseconds: Iceberg's own units, so those comparisons are left as they are.</li>
 * </ul>
 * <p>
 * <b>A comparison the engine cannot make is given up.</b> The engine compares a number with a date, time or datetime
 * as incomparable: {@code =} is false, {@code <} and friends are null, but {@code !=} is <b>true</b>, so
 * {@code NOT(=)} is true as well. Under {@code time-to-int}, {@code WHERE t != time("00:00:00.001")} therefore
 * returns every row, while the builder pushes it as "outside that millisecond" and Iceberg skips a file holding only
 * that millisecond. The same holds for a temporal literal against a column that is not temporal at all
 * ({@code WHERE l != time("00:00:00.011")} on a {@code long} column is pushed as {@code l < 11000 OR l >= 12000}), the
 * other way round (a number against a column read as a date, time or datetime), for a string, number or boolean
 * against a column of another of those, and for two different temporal types. The filter builder cannot see the
 * column's type, so this is where it is caught. Such a comparison is replaced by
 * {@code alwaysTrue}, which only ever admits more files and row groups; the engine still applies the real predicate.
 * So is one whose literal kind the builder recorded as ambiguous, or a fractional number, which none of these units
 * holds exactly.
 * <p>
 * The weakening rules are those of {@link TimestampZonePredicateRewriter}: giving up a predicate under a {@code NOT}
 * would strengthen the negation, so a {@code NOT} over anything given up is given up whole. The conversions above are
 * exact, not widened, so they stay correct under any number of {@code NOT}s.
 */
public final class TemporalAsNumberPredicateRewriter {

    private static final long MICROS_PER_MILLI = 1000L;

    /** What the engine compares a column's value or a literal as. */
    private enum Domain {
        NUMBER,
        STRING,
        BOOLEAN,
        DATE,
        TIME,
        DATETIME,
        OTHER
    }

    /** A rewritten expression, and whether anything under it was given up rather than converted exactly. */
    private record Rewritten(Expression expression, boolean weakened) {
    }

    private static final Rewritten GIVEN_UP = new Rewritten(Expressions.alwaysTrue(), true);

    private TemporalAsNumberPredicateRewriter() {
    }

    /**
     * @param expression      the pushed filter, or {@code null}
     * @param schema          the Iceberg schema the filter will be bound against
     * @param literalKinds    reference name -> the kind of literal it is compared with, from
     *                        {@link IcebergTableFilterEvaluatorFactory#getLiteralKinds()}; may be {@code null}
     * @param dateAsInt       {@code date-to-int}
     * @param timeAsInt       {@code time-to-int}
     * @param timestampAsLong {@code timestamp-to-long}
     * @return an expression in which Iceberg reads every temporal comparison in the unit the engine compares
     */
    public static Expression rewrite(Expression expression, Schema schema, Map<String, String> literalKinds,
            boolean dateAsInt, boolean timeAsInt, boolean timestampAsLong) {
        if (expression == null || schema == null) {
            return expression;
        }
        Options options = new Options(schema, literalKinds, dateAsInt, timeAsInt, timestampAsLong);
        return rewriteNode(expression, options).expression();
    }

    private record Options(Schema schema, Map<String, String> literalKinds, boolean dateAsInt, boolean timeAsInt,
            boolean timestampAsLong) {
    }

    private static Rewritten rewriteNode(Expression expression, Options options) {
        if (expression instanceof And) {
            Rewritten left = rewriteNode(((And) expression).left(), options);
            Rewritten right = rewriteNode(((And) expression).right(), options);
            return new Rewritten(Expressions.and(left.expression(), right.expression()),
                    left.weakened() || right.weakened());
        } else if (expression instanceof Or) {
            // A side given up is alwaysTrue, which only widens the disjunction
            Rewritten left = rewriteNode(((Or) expression).left(), options);
            Rewritten right = rewriteNode(((Or) expression).right(), options);
            return new Rewritten(Expressions.or(left.expression(), right.expression()),
                    left.weakened() || right.weakened());
        } else if (expression instanceof Not) {
            // A weaker child yields a stronger negation, so the negation of anything given up is given up whole
            Rewritten child = rewriteNode(((Not) expression).child(), options);
            return child.weakened() ? GIVEN_UP : new Rewritten(Expressions.not(child.expression()), false);
        } else if (expression instanceof UnboundPredicate) {
            return rewritePredicate((UnboundPredicate<?>) expression, options);
        }
        return new Rewritten(expression, false);
    }

    private static Rewritten rewritePredicate(UnboundPredicate<?> predicate, Options options) {
        if (!(predicate.term() instanceof NamedReference)) {
            return new Rewritten(predicate, false);
        }
        String name = ((NamedReference<?>) predicate.term()).name();
        Type type = options.schema().findType(name);
        Domain columnDomain = type == null ? null : columnDomain(type, options);
        if (columnDomain == null) {
            // a type this does not model (uuid, binary, nested), or a name the schema does not resolve
            return new Rewritten(predicate, false);
        }
        Object value = literalValue(predicate);
        if (value == null) {
            // IS NULL and friends carry no value, so nothing is converted; a set predicate is given up
            return predicate.op() == Expression.Operation.IN || predicate.op() == Expression.Operation.NOT_IN ? GIVEN_UP
                    : new Rewritten(predicate, false);
        }
        String kind = options.literalKinds() == null ? null : options.literalKinds().get(name);
        if (kind == null) {
            // No record of what the literal was, so a number cannot be told from a temporal literal. Only a column
            // read as a number is at risk from the difference; every other one keeps the handling it always had.
            return columnDomain == Domain.NUMBER ? GIVEN_UP : new Rewritten(predicate, false);
        }
        Domain literalDomain = literalDomain(kind, value);
        if (literalDomain != columnDomain) {
            return GIVEN_UP;
        }
        return columnDomain == Domain.NUMBER && isTemporal(type) ? numberOnNumber(predicate, name, type, value)
                : new Rewritten(predicate, false);
    }

    private static boolean isTemporal(Type type) {
        switch (type.typeId()) {
            case DATE:
            case TIME:
            case TIMESTAMP:
            case TIMESTAMP_NANO:
                return true;
            default:
                return false;
        }
    }

    /** @return the domain the engine compares this column's values in, or {@code null} for a type not modelled */
    private static Domain columnDomain(Type type, Options options) {
        switch (type.typeId()) {
            case INTEGER:
            case LONG:
            case FLOAT:
            case DOUBLE:
            case DECIMAL:
                return Domain.NUMBER;
            case STRING:
                return Domain.STRING;
            case BOOLEAN:
                return Domain.BOOLEAN;
            case DATE:
                return options.dateAsInt() ? Domain.NUMBER : Domain.DATE;
            case TIME:
                return options.timeAsInt() ? Domain.NUMBER : Domain.TIME;
            case TIMESTAMP:
            case TIMESTAMP_NANO:
                return options.timestampAsLong() ? Domain.NUMBER : Domain.DATETIME;
            default:
                return null;
        }
    }

    /** @return the domain of the literal, or {@code null} when the builder saw literals of several kinds */
    private static Domain literalDomain(String kind, Object value) {
        switch (kind) {
            case IcebergTableFilterEvaluatorFactory.DATETIME:
                return Domain.DATETIME;
            case IcebergTableFilterEvaluatorFactory.DATE:
                return Domain.DATE;
            case IcebergTableFilterEvaluatorFactory.TIME:
                return Domain.TIME;
            case IcebergTableFilterEvaluatorFactory.OTHER:
                if (value instanceof Number) {
                    return Domain.NUMBER;
                } else if (value instanceof CharSequence) {
                    return Domain.STRING;
                }
                return value instanceof Boolean ? Domain.BOOLEAN : Domain.OTHER;
            default:
                return null;
        }
    }

    /** A number compared with a temporal column read as a number: pushed in the unit Iceberg reads that column in. */
    private static Rewritten numberOnNumber(UnboundPredicate<?> predicate, String name, Type type, Object value) {
        if (!(value instanceof Long || value instanceof Integer)) {
            // a fractional literal: Iceberg cannot convert it to any of these types, and no unit here holds it exactly
            return GIVEN_UP;
        }
        long literal = ((Number) value).longValue();
        switch (type.typeId()) {
            case TIME:
                return millisOnTime(predicate.op(), name, literal);
            case TIMESTAMP_NANO:
                return nanosOnTimestampNano(predicate.op(), name, literal,
                        ((Types.TimestampNanoType) type).shouldAdjustToUTC());
            case TIMESTAMP:
                // already microseconds; an int literal is widened, since Iceberg converts only a long to a timestamp
                return value instanceof Long ? new Rewritten(predicate, false) : same(predicate.op(), name, literal);
            default:
                // DATE: days on both sides
                return new Rewritten(predicate, false);
        }
    }

    /**
     * The milliseconds {@code time-to-int} returns, as the exact range of stored microseconds that floor to them:
     * {@code L} ms is {@code [1000 L, 1000 L + 1000)} us.
     */
    private static Rewritten millisOnTime(Expression.Operation op, String name, long millis) {
        long start;
        long end;
        try {
            start = Math.multiplyExact(millis, MICROS_PER_MILLI);
            end = Math.addExact(start, MICROS_PER_MILLI);
        } catch (ArithmeticException e) {
            return GIVEN_UP;
        }
        switch (op) {
            case EQ:
                return exact(
                        Expressions.and(Expressions.greaterThanOrEqual(name, start), Expressions.lessThan(name, end)));
            case NOT_EQ:
                return exact(
                        Expressions.or(Expressions.lessThan(name, start), Expressions.greaterThanOrEqual(name, end)));
            case LT:
                return exact(Expressions.lessThan(name, start));
            case LT_EQ:
                return exact(Expressions.lessThan(name, end));
            case GT:
                return exact(Expressions.greaterThanOrEqual(name, end));
            case GT_EQ:
                return exact(Expressions.greaterThanOrEqual(name, start));
            default:
                return GIVEN_UP;
        }
    }

    /**
     * The nanoseconds {@code timestamp-to-long} returns, pushed as the instant they name. A number would be read as
     * microseconds, so the instant is written as an ISO timestamp, which binding parses to nanoseconds exactly.
     */
    private static Rewritten nanosOnTimestampNano(Expression.Operation op, String name, long nanos, boolean withZone) {
        String instant = withZone ? DateTimeUtil.nanosToIsoTimestamptz(nanos) : DateTimeUtil.nanosToIsoTimestamp(nanos);
        return same(op, name, instant);
    }

    /** @return the same comparison against {@code literal}; an operation not modelled is given up */
    private static <T> Rewritten same(Expression.Operation op, String name, T literal) {
        switch (op) {
            case EQ:
                return exact(Expressions.equal(name, literal));
            case NOT_EQ:
                return exact(Expressions.notEqual(name, literal));
            case LT:
                return exact(Expressions.lessThan(name, literal));
            case LT_EQ:
                return exact(Expressions.lessThanOrEqual(name, literal));
            case GT:
                return exact(Expressions.greaterThan(name, literal));
            case GT_EQ:
                return exact(Expressions.greaterThanOrEqual(name, literal));
            default:
                return GIVEN_UP;
        }
    }

    private static Rewritten exact(Expression expression) {
        return new Rewritten(expression, false);
    }

    /** @return the predicate's single literal value, or {@code null} if it has none (or several) */
    private static Object literalValue(UnboundPredicate<?> predicate) {
        try {
            return predicate.literal() == null ? null : predicate.literal().value();
        } catch (RuntimeException e) {
            return null;
        }
    }
}
