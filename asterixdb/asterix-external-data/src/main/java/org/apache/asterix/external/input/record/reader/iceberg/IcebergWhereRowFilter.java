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
package org.apache.asterix.external.input.record.reader.iceberg;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.apache.asterix.external.util.StringOrder;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.BoundLiteralPredicate;
import org.apache.iceberg.expressions.BoundPredicate;
import org.apache.iceberg.expressions.BoundSetPredicate;
import org.apache.iceberg.expressions.BoundUnaryPredicate;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.Not;
import org.apache.iceberg.expressions.Or;
import org.apache.iceberg.expressions.Predicate;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * The per-row filter of an Iceberg scan ({@code compiler.iceberg.rowfilter}). Iceberg's Parquet reader uses the
 * pushed-down filter only to skip files and row groups, and returns every row of a row group it reads. This filter
 * checks each decoded row against its task's residual (the part of the pushed-down filter that the file's partition
 * does not already settle) with Iceberg's own {@link Evaluator}, as Iceberg's generic reader does, so that a row that
 * fails is dropped before it is converted into an ADM record.
 * <p>
 * The SELECT above the scan still applies the full WHERE, so this filter may keep rows the WHERE drops, but must never
 * drop a row the WHERE keeps. File and row-group skipping need the same property only for whole files and row groups;
 * here it must hold for every row. It holds because:
 * <ul>
 * <li>{@code IcebergTableFilterBuilder} pushes only comparisons, IS NULL, starts-with, AND, OR and NOT, and leaves out
 * string ranges whose literal the two engines order differently;</li>
 * <li>{@code TimestampZonePredicateRewriter}, {@code NumericLiteralPredicateRewriter} and the builder's millisecond
 * widening replace or widen every comparison whose literal Iceberg converts or orders differently from the engine
 * (zone-shifted timestamps, float and decimal rounding, -0.0, NaN, sub-millisecond precision);</li>
 * <li>for a null value, Iceberg's evaluator either drops the row where the engine's WHERE drops it too, or keeps it;
 * </li>
 * <li>{@link #guard} leaves to the SELECT the cases that remain: an inequality on a column whose type a literal of
 * another type can convert to (the engine calls such values incomparable, and {@code !=} on them true), and, as a
 * second line of defence, string ranges at or above U+D800 and floating-point comparisons with zero.</li>
 * </ul>
 * Predicates on VARIANT sub-fields never reach the residual: they are removed before scan planning.
 * <p>
 * One instance per reader; not thread-safe.
 */
final class IcebergWhereRowFilter {
    private static final Logger LOGGER = LogManager.getLogger();

    private long tested;
    private long dropped;
    // tasks with nothing left to evaluate: no pushed-down filter, or the partition settles it
    private int tasksNoFilter;
    // tasks with at least one term left to the SELECT, and tasks where that left nothing to evaluate
    private int tasksGuarded;
    private int tasksGuardedAway;
    private int tasksNotBound;
    private boolean notBoundLogged;

    /**
     * Returns the filter to evaluate on the rows of a task, or {@code null} for none. Called once per task, before
     * its read is opened, so that a read path that falls back to another one does not count the task twice.
     */
    Expression filterFor(Expression residual) {
        if (residual == null || residual.op() == Expression.Operation.TRUE) {
            tasksNoFilter++;
            return null;
        }
        return residual;
    }

    /** Returns the rows of one task with {@code filter} applied, or {@code rows} itself when {@code filter} is null. */
    CloseableIterable<Record> apply(Expression filter, CloseableIterable<Record> rows) {
        if (filter == null) {
            return rows;
        }
        TaskFilter taskFilter = new TaskFilter(filter);
        return CloseableIterable.filter(rows, taskFilter::keep);
    }

    /**
     * The evaluator of one task. It is bound on the task's first row, to that row's struct type, because the struct
     * differs between read paths (with deletes the rows carry the delete filter's required columns). A task whose
     * filter cannot be bound keeps every row.
     */
    private final class TaskFilter {
        private final Expression filter;
        private Evaluator evaluator;
        private InternalRecordWrapper wrapper;
        private boolean off;

        TaskFilter(Expression filter) {
            this.filter = filter;
        }

        boolean keep(Record row) {
            if (off) {
                return true;
            }
            if (evaluator == null && !bind(row.struct())) {
                off = true;
                return true;
            }
            tested++;
            if (evaluator.eval(wrapper.wrap(row))) {
                return true;
            }
            dropped++;
            return false;
        }

        private boolean bind(Types.StructType struct) {
            MutableInt guarded = new MutableInt();
            Expression guardedFilter = guard(filter, true, guarded, struct);
            if (guarded.intValue() > 0) {
                tasksGuarded++;
            }
            if (guardedFilter.op() == Expression.Operation.TRUE) {
                tasksGuardedAway++;
                return false;
            }
            try {
                // case-sensitive, as the scan planning that binds the same filter to skip files
                evaluator = new Evaluator(struct, guardedFilter, true);
                // converts dates and timestamps to the representation the bound literals use
                wrapper = new InternalRecordWrapper(struct);
                return true;
            } catch (RuntimeException e) {
                tasksNotBound++;
                if (!notBoundLogged) {
                    notBoundLogged = true;
                    LOGGER.info("Iceberg row filter not applied to a file: {} does not bind to {}: {}", guardedFilter,
                            struct, e.toString());
                }
                return false;
            }
        }
    }

    /**
     * Returns the filter with every term that may not be evaluated here replaced by the constant that keeps the
     * result no stronger: {@code true} under an even number of NOTs, {@code false} under an odd number.
     *
     * @param positive whether {@code e} sits under an even number of NOTs
     * @param guarded incremented once for every term replaced
     * @param struct the row type, which gives the column types
     */
    static Expression guard(Expression e, boolean positive, MutableInt guarded, Types.StructType struct) {
        switch (e.op()) {
            case AND: {
                And and = (And) e;
                return Expressions.and(guard(and.left(), positive, guarded, struct),
                        guard(and.right(), positive, guarded, struct));
            }
            case OR: {
                Or or = (Or) e;
                return Expressions.or(guard(or.left(), positive, guarded, struct),
                        guard(or.right(), positive, guarded, struct));
            }
            case NOT:
                return Expressions.not(guard(((Not) e).child(), !positive, guarded, struct));
            case TRUE:
            case FALSE:
                return e;
            default:
                if (e instanceof Predicate && needsGuard((Predicate<?, ?>) e, positive, struct)) {
                    guarded.increment();
                    return positive ? Expressions.alwaysTrue() : Expressions.alwaysFalse();
                }
                return e;
        }
    }

    /**
     * Returns whether Iceberg's answer for this predicate could drop a row the engine's WHERE keeps:
     * <ul>
     * <li>an inequality ({@code !=}, or {@code =} under an odd number of NOTs) on a column of any type but string and
     * boolean. Iceberg converts the literal to the column's type, so it compares {@code d != 18271} on a date column
     * as {@code d != 2020-01-10}, while the engine finds a date and an integer incomparable and {@code !=} true. The
     * pushed literal no longer says which type it had (a date literal arrives as an int of days), so no inequality on
     * such a column can be trusted. Only string and boolean literals convert to string and boolean columns.
     * Comparisons that are not inequalities are safe: for incomparable values the engine's {@code =} is false and its
     * ordering comparisons are null, so the WHERE drops the row whatever Iceberg answers.</li>
     * <li>an ordering comparison on a string column with a literal that has a character at or above U+D800 (for any
     * other literal the two orders agree at the first difference);</li>
     * <li>any comparison of a float or double column with a literal that converts to zero (a non-zero value, NaN
     * included, compares the same in both).</li>
     * </ul>
     * A predicate on a column not in {@code struct} is left alone: binding then fails and the task is not filtered.
     */
    static boolean needsGuard(Predicate<?, ?> p, boolean positive, Types.StructType struct) {
        Type type;
        Collection<?> values;
        if (p instanceof UnboundPredicate) {
            UnboundPredicate<?> unbound = (UnboundPredicate<?>) p;
            // finds nested fields by their dotted name, as binding does
            Types.NestedField field = struct.asSchema().findField(unbound.ref().name());
            List<? extends Literal<?>> literals = unbound.literals();
            if (field == null || literals == null) {
                return false; // unbindable, or isNull / notNull / isNaN / notNaN, which have no literal
            }
            type = field.type();
            List<Object> literalValues = new ArrayList<>(literals.size());
            for (Literal<?> literal : literals) {
                literalValues.add(valueAs(literal, type));
            }
            values = literalValues;
        } else if (p instanceof BoundLiteralPredicate) {
            // the residuals of Iceberg's scan planning are unbound; the bound cases serve a caller that binds first
            type = ((BoundPredicate<?>) p).term().type();
            values = Collections.singletonList(((BoundLiteralPredicate<?>) p).literal().value());
        } else if (p instanceof BoundSetPredicate) {
            type = ((BoundPredicate<?>) p).term().type();
            values = ((BoundSetPredicate<?>) p).literalSet();
        } else if (p instanceof BoundUnaryPredicate) {
            return false;
        } else {
            return true; // a kind of predicate not known here
        }
        if (isInequality(p.op(), positive) && type.typeId() != Type.TypeID.STRING
                && type.typeId() != Type.TypeID.BOOLEAN) {
            return true;
        }
        boolean floating = type.typeId() == Type.TypeID.DOUBLE || type.typeId() == Type.TypeID.FLOAT;
        boolean stringOrdering = isOrdering(p.op()) && type.typeId() == Type.TypeID.STRING;
        for (Object value : values) {
            if (floating && value instanceof Number && ((Number) value).doubleValue() == 0.0d) {
                return true;
            }
            if (stringOrdering && value instanceof CharSequence
                    && StringOrder.rangeOrdersDifferently((CharSequence) value)) {
                return true;
            }
        }
        return false;
    }

    /** The literal's value after the conversion binding applies, or its own value when it does not convert. */
    private static Object valueAs(Literal<?> literal, Type type) {
        try {
            Literal<?> converted = literal.to(type);
            if (converted != null) {
                return converted.value();
            }
        } catch (RuntimeException e) {
            // an above-max or below-min sentinel has no value; the literal as written decides
        }
        return literal.value();
    }

    /** Whether the predicate acts as an inequality, given the parity of the NOTs above it. */
    private static boolean isInequality(Expression.Operation op, boolean positive) {
        switch (op) {
            case NOT_EQ:
            case NOT_IN:
                return positive;
            case EQ:
            case IN:
                return !positive;
            default:
                return false;
        }
    }

    private static boolean isOrdering(Expression.Operation op) {
        return op == Expression.Operation.LT || op == Expression.Operation.LT_EQ || op == Expression.Operation.GT
                || op == Expression.Operation.GT_EQ;
    }

    long tested() {
        return tested;
    }

    long dropped() {
        return dropped;
    }

    int tasksNoFilter() {
        return tasksNoFilter;
    }

    int tasksGuarded() {
        return tasksGuarded;
    }

    int tasksGuardedAway() {
        return tasksGuardedAway;
    }

    int tasksNotBound() {
        return tasksNotBound;
    }

    void logSummary(int tasks) {
        if (LOGGER.isDebugEnabled()) {
            LOGGER.debug(
                    "Iceberg row filter: {} tasks, {} rows evaluated, {} dropped, {} tasks with no filter left, "
                            + "{} tasks with a term left to the SELECT, {} of them with nothing left to evaluate, "
                            + "{} tasks not bound",
                    tasks, tested, dropped, tasksNoFilter, tasksGuarded, tasksGuardedAway, tasksNotBound);
        }
    }
}
