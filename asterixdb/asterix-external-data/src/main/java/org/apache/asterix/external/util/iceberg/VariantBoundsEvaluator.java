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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Map;

import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.external.util.StringOrder;
import org.apache.hyracks.api.exceptions.IWarningCollector;
import org.apache.hyracks.api.exceptions.Warning;
import org.apache.hyracks.util.LogRedactionUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Not;
import org.apache.iceberg.expressions.Or;
import org.apache.iceberg.expressions.UnboundExtract;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.variants.PhysicalType;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantValue;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Decides whether a data file can be skipped for a predicate on a shredded {@code VARIANT} sub-field, by comparing the
 * literal against the sub-field's lower/upper bounds recorded in the manifest.
 * <p>
 * This duplicates what Iceberg's {@code InclusiveMetricsEvaluator} is meant to do, because on Iceberg 1.11.0 that
 * evaluator cannot read variant bounds back out of a manifest: it does not force little-endian and throws
 * {@code IllegalArgumentException: Unsupported byte order: big endian} (fixed upstream by apache/iceberg PR #15384,
 * in review at the time of writing). Bounds read with the correct byte order are perfectly valid, so the data is
 * usable today — only Iceberg's reader of it is broken. When that fix ships, delete this class and hand the extract
 * predicate to {@code TableScan.filter(..)} instead.
 * <p>
 * <b>Safety model.</b> Skipping a file that could contain a matching row silently loses data, so every branch here
 * fails towards keeping the file. A file is dropped only when the bounds <em>prove</em> no row can match. Anything
 * unexpected — bounds absent, buffer unparseable, sub-field missing from the bound object, a type pairing we cannot
 * compare, an operator we do not model, a {@code NOT} — returns "might match".
 * <p>
 * <b>Known semantics inherited from the format.</b> Bounds for a variant sub-field are only collected for values that
 * match the shredded type (see the Iceberg variant-metadata proposal), so a mixed-type sub-field's bounds describe
 * only the type-aligned values. This evaluator therefore only ever compares like with like: if the literal's type does
 * not match the bound's type, it keeps the file rather than guessing.
 *
 * <h2>TODO(iceberg-15384): remove this class and everything below once the Iceberg fix is merged <b>and</b>
 * included</h2>
 *
 * Tracking: <a href="https://github.com/apache/iceberg/pull/15384">apache/iceberg#15384</a> — "Api: Support variant
 * extract and fix manifest bounds byte order" (open and in review at the time of writing). The trigger for removal is
 * that PR being merged upstream <em>and</em> the Iceberg release this build depends on having picked it up (1.11.0 at
 * the time of writing): merged-but-unreleased is not enough, because the defect is still in the jar we compile and run
 * against. The tripwire test named below is what tells you the condition is met — it fails on the upgrade.
 * <p>
 * It fixes <em>all three</em> defects that forced the workarounds:
 * <ol>
 * <li>{@code ExpressionUtil.describe} throwing {@code Unsupported term: extract(..)}, which makes
 * {@code SnapshotScan.planFiles()} fail while logging the filter (so an extract predicate cannot be given to
 * {@code TableScan.filter(..)} at all); and</li>
 * <li>{@code InclusiveMetricsEvaluator.parseBounds} not forcing little-endian, so variant bounds read back from a
 * manifest throw {@code Unsupported byte order: big endian}; and</li>
 * <li>{@code PathUtil.parse} rejecting bracket paths, which leaves a sub-field named with a dot inexpressible — the
 * PR's own review raised exactly this ("use bracket for field names with dot, or other special characters"). Until it
 * ships, {@link VariantPredicateRewriter} declines those paths instead of guessing.</li>
 * </ol>
 *
 * <b>Removal checklist</b> — every site carries the marker {@code iceberg-15384}, so {@code grep -rn "iceberg-15384"}
 * finds them all:
 * <ul>
 * <li>delete this class and its tests ({@code VariantBoundsEvaluatorTest}, {@code VariantBoundsAllTypesTest}) — the
 * type/corner-case coverage should be re-pointed at Iceberg's evaluator rather than deleted outright;</li>
 * <li>in {@code IcebergParquetRecordReaderFactory#configure}: drop the extract/non-extract filter split, the
 * {@code includeColumnStats(..)} call and the per-task evaluation loop, and simply pass the rewritten expression to
 * {@code scan.filter(..)} — that also restores manifest-level short-circuiting, which the local loop cannot do;</li>
 * <li>in {@link VariantPredicateRewriter}: delete {@code containsExtractTerm}, {@code withoutExtractTerms},
 * {@code toBoundKey} and {@code extractTermColumns}, and switch path building from dot notation to the bracket form
 * that #15384 introduces, which also removes the dotted-field-name restriction;</li>
 * <li>the tripwire test {@code scanWorkaround_icebergCannotSanitizeExtract} will start failing on upgrade — that is
 * its purpose; delete it once the workarounds are gone.</li>
 * </ul>
 * Note that {@link VariantSchemaClipper}, {@link RequestedVariantPaths}, {@link VariantProjectionPlan} and the
 * projected Parquet reader are <em>not</em> affected: they implement column projection, which #15384 does not address.
 * <p>
 * <b>Row groups.</b> The same evaluation also skips row groups, on {@link VariantRowGroupBounds}. That use is not
 * covered by #15384: Iceberg's {@code ParquetMetricsRowGroupFilter} answers "might match" for every extract term
 * (1.12.0). Until Iceberg evaluates extract terms on row-group statistics, keep the comparison logic and
 * {@link Bounds} when removing the manifest workaround, and keep handing the variant predicate to the readers.
 */
public final class VariantBoundsEvaluator {

    private static final Logger LOGGER = LogManager.getLogger();
    private static final long NANOS_PER_MICRO = 1000L;

    private final Schema schema;
    private final Expression expression;
    private final IWarningCollector warningCollector;
    private final TemporalReadOptions temporalOptions;

    public VariantBoundsEvaluator(Schema schema, Expression expression, IWarningCollector warningCollector) {
        this(schema, expression, warningCollector, TemporalReadOptions.DEFAULT);
    }

    /**
     * @param temporalOptions how the collection reads temporal values; decides whether a temporal bound is in the
     *                        frame the engine compares in
     */
    public VariantBoundsEvaluator(Schema schema, Expression expression, IWarningCollector warningCollector,
            TemporalReadOptions temporalOptions) {
        this.schema = schema;
        this.expression = expression;
        this.warningCollector = warningCollector;
        this.temporalOptions = temporalOptions;
    }

    /**
     * Reports that a sub-field's bounds could not be evaluated, so its files could not be skipped.
     * <p>
     * Raised as a warning and not only logged, because the consequence is invisible otherwise: results stay correct and
     * only the number of files read changes, so bounds that stopped being readable look like the optimization simply not
     * helping. The warning names the sub-field rather than the data file: the sub-field is the actionable part, it is
     * stable across every file in the scan so repeats fold into a single count, and it keeps the message free of a
     * path. The failing file, and the cause, go to the debug log instead - with the location redacted, since a log is
     * not the requester's to read.
     */
    private void warnBoundsNotEvaluated(String subField) {
        if (warningCollector != null && warningCollector.shouldWarn()) {
            warningCollector.warn(Warning.of(null, ErrorCode.ICEBERG_VARIANT_BOUNDS_NOT_EVALUATED, subField));
        }
    }

    /**
     * @return {@code true} if {@code file} might contain a row matching the expression (so it must be read), and
     *         {@code false} only when the manifest bounds prove that it cannot.
     */
    public boolean mightMatch(ContentFile<?> file) {
        return mightMatch(new ManifestBounds(file), LogRedactionUtil.userData(file.location()));
    }

    /**
     * Same decision as {@link #mightMatch(ContentFile)}, against any source of per-sub-field bounds, such as the
     * column-chunk statistics of one Parquet row group ({@link VariantRowGroupBounds}).
     *
     * @param where names the file or row group for the debug log only
     * @return {@code true} if the scope the bounds describe might contain a matching row, and {@code false} only when
     *         the bounds prove that it cannot
     */
    public boolean mightMatch(Bounds bounds, String where) {
        try {
            return eval(expression, bounds);
        } catch (RuntimeException e) {
            // A pure backstop: unlike the bound-decoding catch below, NO reachable thrower is known here. Every step of
            // eval is null- and type-guarded, and the one Iceberg call that can throw on an unexpected shape
            // (VariantValue.asObject) is guarded by an explicit type check. It is kept because the alternative is that
            // an unforeseen bug in bounds evaluation fails the query outright, when this is only an optimization —
            // "might match" costs a read. If this ever fires, the log is the only trace, hence logging the cause.
            LOGGER.debug("variant bounds evaluation failed for {}; keeping it", where, e);
            warnBoundsNotEvaluated(String.join(", ", VariantPredicateRewriter.extractTermColumns(expression)));
            return true;
        }
    }

    private boolean eval(Expression expr, Bounds bounds) {
        if (expr instanceof And) {
            And and = (And) expr;
            // Either side proving "cannot match" is enough to skip the file.
            return eval(and.left(), bounds) && eval(and.right(), bounds);
        } else if (expr instanceof Or) {
            Or or = (Or) expr;
            return eval(or.left(), bounds) || eval(or.right(), bounds);
        } else if (expr instanceof Not) {
            return true; // not modelled; keep
        } else if (expr instanceof UnboundPredicate) {
            return evalPredicate((UnboundPredicate<?>) expr, bounds);
        }
        return true; // alwaysTrue/alwaysFalse and bound predicates: not our concern
    }

    private boolean evalPredicate(UnboundPredicate<?> predicate, Bounds bounds) {
        if (!(predicate.term() instanceof UnboundExtract)) {
            // Not an extract term, so there are no sub-field bounds to consult and the file is kept. Two shapes reach
            // here: an ordinary column predicate, which Iceberg's own planning already applied; and a variant
            // sub-field predicate the rewrite declined, which was stripped from the pushed filter and so was applied
            // by nobody — the engine evaluates it against the rows instead. Keeping the file is correct for both.
            return true;
        }
        UnboundExtract<?> extract = (UnboundExtract<?>) predicate.term();
        NestedField column = schema.findField(extract.ref().name());
        if (column == null) {
            return true;
        }
        Object literal = predicate.literal() == null ? null : predicate.literal().value();
        if (literal == null) {
            return true;
        }
        String boundKey = VariantPredicateRewriter.toBoundKey(extract.path());
        if (boundKey == null) {
            return true;
        }
        VariantValue lowerBound = bounds.lower(column, extract.path(), boundKey);
        VariantValue upperBound = bounds.upper(column, extract.path(), boundKey);
        Type literalType = extract.type();
        Object lower = comparableBound(lowerBound, literalType);
        Object upper = comparableBound(upperBound, literalType);
        if (lower == null && upper == null) {
            return true; // no usable bounds for this sub-field (not shredded here, or stats absent)
        }
        if (literalType instanceof Types.TimestampType && temporalOptions.zone() != null
                && (isZoned(lowerBound) || isZoned(upperBound))) {
            // A zoned value is read back shifted into the configured timezone, and the literal is written in that
            // shifted frame, while the bound is UTC. Convert the literal back exactly as the native-column rewrite
            // does; a local time a DST change skips or repeats has no single UTC instant, so nothing is proved then.
            if (lower != null && upper != null && isZoned(lowerBound) != isZoned(upperBound)) {
                return true;
            }
            Long stored = TimestampZonePredicateRewriter.toStoredFrame(((Number) literal).longValue(),
                    temporalOptions.zone());
            if (stored == null) {
                return true;
            }
            literal = stored;
        }
        if (literalType instanceof Types.TimestampType && (isNanos(lowerBound) || isNanos(upperBound))) {
            // A timestamp literal is microseconds; a nanosecond bound is compared at its own scale. The literal is a
            // whole millisecond after the filter builder's widening, so scaling it up is exact.
            if (lower != null && upper != null && isNanos(lowerBound) != isNanos(upperBound)) {
                return true;
            }
            try {
                literal = Math.multiplyExact(((Number) literal).longValue(), NANOS_PER_MICRO);
            } catch (ArithmeticException e) {
                return true; // outside what nanoseconds since the epoch can hold; nothing can be proved
            }
        }

        if (literal instanceof CharSequence && isRange(predicate.op())
                && StringOrder.rangeOrdersDifferently((CharSequence) literal)) {
            return true; // bounds are in code-point order, the engine compares UTF-16 code units
        }
        switch (predicate.op()) {
            case EQ:
                // cannot match if literal is strictly outside [lower, upper]
                return !(isLess(literal, lower) || isGreater(literal, upper));
            case LT:
                return !isGreaterOrEqual(lower, literal); // all values >= literal -> no row is < literal
            case LT_EQ:
                return !isGreater(lower, literal);
            case GT:
                // A floating-point upper bound leaves NaN out, while the engine orders NaN above every number, so a
                // NaN row can match "> literal" whatever the bound says.
                return isFloatingPoint(upper) || !isLessOrEqual(upper, literal);
            case GT_EQ:
                return isFloatingPoint(upper) || !isLess(upper, literal);
            case NOT_EQ:
            default:
                // NOT_EQ can only be excluded when every value equals the literal, and nulls make that unsafe to
                // infer from bounds alone. Other operators are not modelled.
                return true;
        }
    }

    /**
     * Where the lower and upper bounds of a shredded sub-field come from: a data file's manifest entry, or one row
     * group's column-chunk statistics. Either method returns {@code null} when it has no bound it can vouch for, which
     * keeps the file or row group. A non-null bound is a promise that <em>every</em> value of the sub-field in that
     * scope that a predicate on it can match lies on the right side of it.
     */
    public interface Bounds {
        /**
         * @param column   the variant column, as found in the evaluator's schema
         * @param dotPath  the extract term's path, as {@code $.a.b}
         * @param boundKey the same path in the manifest's bound-key form, as {@code $['a']['b']}
         */
        VariantValue lower(NestedField column, String dotPath, String boundKey);

        /** @see #lower */
        VariantValue upper(NestedField column, String dotPath, String boundKey);
    }

    /** Bounds read from a data file's manifest entry. */
    private final class ManifestBounds implements Bounds {
        private final ContentFile<?> file;

        private ManifestBounds(ContentFile<?> file) {
            this.file = file;
        }

        @Override
        public VariantValue lower(NestedField column, String dotPath, String boundKey) {
            return boundValue(file.lowerBounds(), column.name(), column.fieldId(), boundKey);
        }

        @Override
        public VariantValue upper(NestedField column, String dotPath, String boundKey) {
            return boundValue(file.upperBounds(), column.name(), column.fieldId(), boundKey);
        }
    }

    /** Reads a sub-field's bound out of the manifest bound map, or {@code null} when unavailable. */
    private VariantValue boundValue(Map<Integer, ByteBuffer> bounds, String columnName, int fieldId, String boundKey) {
        if (bounds == null) {
            return null;
        }
        ByteBuffer buffer = bounds.get(fieldId);
        if (buffer == null) {
            return null;
        }
        try {
            // The manifest hands back a big-endian buffer; the variant encoding is little-endian.
            Variant variant = Variant.from(buffer.duplicate().order(ByteOrder.LITTLE_ENDIAN));
            VariantValue value = variant.value();
            if (value.type() != PhysicalType.OBJECT) {
                // Not a failure: a variant column whose value is a scalar rather than an object has a scalar bound, and
                // there is no sub-field in it to compare against. Checked rather than left to asObject()'s
                // IllegalArgumentException, so an ordinary table shape does not travel the error path and warn.
                return null;
            }
            return value.asObject().get(boundKey);
        } catch (RuntimeException e) {
            // Reached when the bound is not a decodable variant at all. Concretely: VariantUtil raises
            // IllegalArgumentException or UnsupportedOperationException on an unrecognised header or type byte, and a
            // truncated buffer surfaces as IndexOutOfBoundsException or BufferUnderflowException from the buffer reads.
            // The catch stays broad because that last group comes from the JDK and the set is not worth enumerating;
            // being wrong about the type would fail the query, which is the outcome this guard exists to prevent.
            LOGGER.debug("unparseable variant bound for field id {} at {}", fieldId, boundKey, e);
            warnBoundsNotEvaluated(columnName + "." + boundKey);
            return null;
        }
    }

    /**
     * Returns the bound's Java value when it can be compared with a literal of {@code literalType}, and {@code null}
     * otherwise so the file is kept.
     * <p>
     * A timestamp, date or time literal (see {@code VariantPredicateRewriter#extractTypeFor}) is compared only with
     * bounds of its own family, as epoch counts: a timestamp with {@code TIMESTAMPNTZ} and {@code TIMESTAMPTZ} in
     * microseconds and their {@code _NANOS} forms in nanoseconds, a date with {@code DATE} days, a time with
     * {@code TIME} microseconds. A {@code TIMESTAMPTZ} value is read back shifted into the configured timezone, so
     * with one configured the literal is converted to UTC before it is compared (see {@code evalPredicate}). Bounds
     * exist only when
     * every value of the sub-field in the file has the shredded type (Iceberg drops them otherwise), so a row of
     * another type cannot hide outside them. Any other literal goes through {@link #supportedPrimitive}.
     */
    private Object comparableBound(VariantValue value, Type literalType) {
        if (value == null) {
            return null;
        }
        if (literalType instanceof Types.TimestampType) {
            switch (value.type()) {
                case TIMESTAMPNTZ:
                case TIMESTAMPNTZ_NANOS:
                case TIMESTAMPTZ:
                case TIMESTAMPTZ_NANOS:
                    return value.asPrimitive().get();
                default:
                    return null;
            }
        }
        if (literalType instanceof Types.DateType) {
            return value.type() == PhysicalType.DATE ? value.asPrimitive().get() : null;
        }
        if (literalType instanceof Types.TimeType) {
            return value.type() == PhysicalType.TIME ? value.asPrimitive().get() : null;
        }
        return supportedPrimitive(value);
    }

    private static boolean isZoned(VariantValue value) {
        return value != null
                && (value.type() == PhysicalType.TIMESTAMPTZ || value.type() == PhysicalType.TIMESTAMPTZ_NANOS);
    }

    private static boolean isNanos(VariantValue value) {
        return value != null
                && (value.type() == PhysicalType.TIMESTAMPTZ_NANOS || value.type() == PhysicalType.TIMESTAMPNTZ_NANOS);
    }

    /**
     * Returns the bound's Java value only for physical types this evaluator can compare soundly, and {@code null}
     * otherwise so the file is kept.
     * <p>
     * The exclusions matter. Temporal values (DATE, TIME, the TIMESTAMP variants) surface as plain {@code Integer} /
     * {@code Long} epoch counts, so they would silently compare "successfully" against an ordinary numeric literal and
     * could prune on a comparison the query engine never intended. BINARY, UUID, NULL, and nested object/array values
     * have no ordering we should assume here.
     */
    private static Object supportedPrimitive(VariantValue value) {
        switch (value.type()) {
            case BOOLEAN_TRUE:
            case BOOLEAN_FALSE:
            case INT8:
            case INT16:
            case INT32:
            case INT64:
            case FLOAT:
            case DOUBLE:
            case DECIMAL4:
            case DECIMAL8:
            case DECIMAL16:
            case STRING:
                return value.asPrimitive().get();
            default:
                return null;
        }
    }

    private static boolean isRange(Expression.Operation op) {
        return op == Expression.Operation.LT || op == Expression.Operation.LT_EQ || op == Expression.Operation.GT
                || op == Expression.Operation.GT_EQ;
    }

    // ---- comparisons: every helper returns false when the pair cannot be compared, so callers keep the file ----

    private static boolean isLess(Object a, Object b) {
        Integer c = compare(a, b);
        return c != null && c < 0;
    }

    private static boolean isLessOrEqual(Object a, Object b) {
        Integer c = compare(a, b);
        return c != null && c <= 0;
    }

    private static boolean isGreater(Object a, Object b) {
        Integer c = compare(a, b);
        return c != null && c > 0;
    }

    private static boolean isGreaterOrEqual(Object a, Object b) {
        Integer c = compare(a, b);
        return c != null && c >= 0;
    }

    /**
     * Compares a bound value with a literal, or returns {@code null} when the pair is not comparable — a differing
     * kind (number vs string), an unsupported type, or a null operand. Returning {@code null} makes every caller
     * behave as "cannot prove anything", so the file is kept.
     */
    private static Integer compare(Object a, Object b) {
        if (a == null || b == null) {
            return null;
        }
        if (a instanceof Number && b instanceof Number) {
            Number na = (Number) a;
            Number nb = (Number) b;
            // A decimal is compared as its double, never exactly: the engine reads a variant decimal through
            // decimal-to-double, so a 34-digit decimal next to 0.1 reads back AS 0.1, and an exact comparison would
            // prune the file of a row the engine matches. Rounding to double never reverses an order, so a file's
            // rounded bounds still enclose every value it holds as the engine sees them. Never go through
            // longValue() either: a DECIMAL16 bound overflows a long.
            if (na instanceof BigDecimal || nb instanceof BigDecimal || na instanceof Double || nb instanceof Double) {
                double da = na.doubleValue();
                double db = nb.doubleValue();
                if (Double.isNaN(da) || Double.isNaN(db)) {
                    return null; // NaN has no ordering; refuse to prune
                }
                // IEEE comparison, deliberately NOT Double.compare: that imposes a total order in which -0.0 < 0.0,
                // while the query engine treats them as equal. Iceberg widens a zero bound to [-0.0, 0.0], so the
                // total order would let us prune a file whose value is -0.0 for a "= 0.0" predicate, dropping a row
                // that really matches.
                if (da < db) {
                    return -1;
                }
                return da > db ? 1 : 0;
            }
            if (na instanceof Float || nb instanceof Float) {
                // With no double on either side the engine compares a float with an integer in float precision,
                // converting through double exactly as here, so 16777217 reads as the float 16777216. Comparing as
                // doubles would tell them apart and prune a file whose row the engine matches.
                float fa = (float) na.doubleValue();
                float fb = (float) nb.doubleValue();
                if (Float.isNaN(fa) || Float.isNaN(fb)) {
                    return null;
                }
                if (fa < fb) {
                    return -1;
                }
                return fa > fb ? 1 : 0;
            }
            return Long.compare(na.longValue(), nb.longValue());
        }
        if (a instanceof CharSequence && b instanceof CharSequence) {
            // the order the bounds were written in; String.compareTo is UTF-16 order and misplaces supplementary
            // characters against U+E000..U+FFFF
            return Comparators.charSequences().compare((CharSequence) a, (CharSequence) b);
        }
        if (a instanceof Boolean && b instanceof Boolean) {
            return Boolean.compare((Boolean) a, (Boolean) b);
        }
        return null;
    }

    private static boolean isFloatingPoint(Object n) {
        return n instanceof Double || n instanceof Float;
    }
}
