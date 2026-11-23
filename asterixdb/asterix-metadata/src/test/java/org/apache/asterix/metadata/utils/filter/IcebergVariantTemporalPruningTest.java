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
package org.apache.asterix.metadata.utils.filter;

import static org.apache.asterix.metadata.utils.filter.IcebergTableFilterBuilder.buildComparisonExpression;

import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongFunction;

import org.apache.asterix.external.input.filter.IcebergTableFilterEvaluatorFactory;
import org.apache.asterix.external.util.MillisecondChronon;
import org.apache.asterix.external.util.TimestampZoneProjector;
import org.apache.asterix.external.util.iceberg.TemporalReadOptions;
import org.apache.asterix.external.util.iceberg.VariantBoundsEvaluator;
import org.apache.asterix.external.util.iceberg.VariantPredicateRewriter;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.hyracks.algebricks.core.algebra.functions.AlgebricksBuiltinFunctions;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.variants.ShreddedObject;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.VariantValue;
import org.apache.iceberg.variants.Variants;
import org.junit.Assert;
import org.junit.Test;

/**
 * Data-file pruning on a temporal variant sub-field, driven through the whole chain a query takes: the filter builder's
 * comparison (with its millisecond widening), the variant rewrite with the recorded literal kind, and
 * {@link VariantBoundsEvaluator} reading the file's variant bounds.
 * <p>
 * Each verdict is checked against the engine's own answer, computed here from the stored values with the narrowing the
 * parser applies ({@link MillisecondChronon#narrow}): a file must be read if and only if some value inside its bounds
 * satisfies the comparison. "Only if" is the optimization; "if" is correctness, since a wrongly skipped file silently
 * drops rows.
 */
public class IcebergVariantTemporalPruningTest {

    private static final String REF = "v.ts";
    private static final int VARIANT_FIELD_ID = 2;
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(VARIANT_FIELD_ID, "v", Types.VariantType.get()));
    private static final String BOUND_KEY = "$['ts']";
    private static final long MICROS_PER_MILLI = 1000L;

    private static final FunctionIdentifier[] OPERATORS =
            { AlgebricksBuiltinFunctions.EQ, AlgebricksBuiltinFunctions.NEQ, AlgebricksBuiltinFunctions.LT,
                    AlgebricksBuiltinFunctions.LE, AlgebricksBuiltinFunctions.GT, AlgebricksBuiltinFunctions.GE };

    /** Whole-millisecond datetime literals in micros: a modern instant, the epoch neighbourhood, and pre-1970. */
    private static final long[] DATETIME_LITERALS =
            { 1773565200123000L, 2000L, 1000L, 0L, -1000L, -2000L, -1773565200123000L };

    /** File ranges in micros relative to the literal: before, inside, across and after its millisecond. */
    private static final long[][] RANGES = { { -5000, -1000 }, { -1000, 500 }, { 1, 500 }, { 500, 999 }, { 1000, 5000 },
            { 0, 0 }, { 456, 456 }, { -5000, 5000 }, { 999, 1000 }, { -1, 1 }, { -1999, -1001 } };

    /** One stored encoding of a timestamp sub-field: how a value in micros becomes a bound, and its unit. */
    private enum Encoding {
        TIMESTAMPTZ(Variants::ofTimestamptz, false, true),
        TIMESTAMPNTZ(Variants::ofTimestampntz, false, false),
        TIMESTAMPTZ_NANOS(Variants::ofTimestamptzNanos, true, true),
        TIMESTAMPNTZ_NANOS(Variants::ofTimestampntzNanos, true, false);

        final LongFunction<VariantValue> of;
        final boolean nanos;
        final boolean utcAdjusted;

        Encoding(LongFunction<VariantValue> of, boolean nanos, boolean utcAdjusted) {
            this.of = of;
            this.nanos = nanos;
            this.utcAdjusted = utcAdjusted;
        }
    }

    // ---------------------------------------------------------------- the property

    @Test
    public void timestampFileIsReadExactlyWhenItCouldHoldAMatch() {
        int checked = 0;
        int pruned = 0;
        for (Encoding encoding : Encoding.values()) {
            for (long literal : DATETIME_LITERALS) {
                for (FunctionIdentifier op : OPERATORS) {
                    Expression rewritten = rewrittenDatetime(op, literal, TemporalReadOptions.DEFAULT);
                    for (long[] r : RANGES) {
                        // A nanosecond file reaches past the micro range on both sides, so sub-microsecond values at
                        // the edges are covered too.
                        long lo = encoding.nanos ? (literal + r[0]) * 1000L - 499 : literal + r[0];
                        long hi = encoding.nanos ? (literal + r[1]) * 1000L + 499 : literal + r[1];
                        boolean couldMatch = rangeCouldMatch(op, lo, hi, encoding.nanos, millis(literal, false));
                        boolean read = reads(rewritten, encoding.of.apply(lo), encoding.of.apply(hi),
                                TemporalReadOptions.DEFAULT);
                        Assert.assertEquals(encoding + " op=" + op.getName() + " literal=" + literal + " file=[" + lo
                                + "," + hi + "]", couldMatch, read);
                        checked++;
                        pruned += read ? 0 : 1;
                    }
                }
            }
        }
        Assert.assertEquals(4 * 7 * 6 * RANGES.length, checked);
        // Without this the property above would also hold for an evaluator that never prunes anything.
        Assert.assertTrue("expected a large share of files to be pruned, got " + pruned, pruned > checked / 4);
    }

    @Test
    public void dateFileIsReadExactlyWhenItCouldHoldAMatch() {
        int checked = 0;
        for (int literal : new int[] { 19723, 1, 0, -1, -19723 }) {
            for (FunctionIdentifier op : OPERATORS) {
                Expression pushed = buildComparisonExpression(op, REF, literal, ATypeTag.DATE);
                Expression rewritten =
                        rewrite(pushed, IcebergTableFilterEvaluatorFactory.DATE, TemporalReadOptions.DEFAULT);
                for (int[] r : new int[][] { { -10, -1 }, { -1, 1 }, { 0, 0 }, { 1, 10 }, { -10, 10 } }) {
                    int lo = literal + r[0];
                    int hi = literal + r[1];
                    boolean couldMatch = false;
                    for (long v = lo; v <= hi; v++) {
                        couldMatch |= holds(op, v, literal);
                    }
                    boolean read =
                            reads(rewritten, Variants.ofDate(lo), Variants.ofDate(hi), TemporalReadOptions.DEFAULT);
                    String what = "DATE op=" + op.getName() + " literal=" + literal + " file=[" + lo + "," + hi + "]";
                    if (op.equals(AlgebricksBuiltinFunctions.NEQ)) {
                        // An un-widened != is never pruned on (nulls make "every value equals the literal" unsafe to
                        // read off bounds), so only the safe direction is checked for it.
                        Assert.assertTrue(what, read || !couldMatch);
                    } else {
                        Assert.assertEquals(what, couldMatch, read);
                    }
                    checked++;
                }
            }
        }
        Assert.assertEquals(5 * 6 * 5, checked);
    }

    @Test
    public void timeFileIsReadExactlyWhenItCouldHoldAMatch() {
        int checked = 0;
        for (long literal : new long[] { 43200123000L, 1000L, 0L, 86399999000L }) {
            for (FunctionIdentifier op : OPERATORS) {
                Expression pushed = buildComparisonExpression(op, REF, literal, ATypeTag.TIME);
                Expression rewritten =
                        rewrite(pushed, IcebergTableFilterEvaluatorFactory.TIME, TemporalReadOptions.DEFAULT);
                for (long[] r : RANGES) {
                    long lo = Math.max(0, literal + r[0]);
                    long hi = Math.max(lo, literal + r[1]);
                    boolean couldMatch = rangeCouldMatch(op, lo, hi, false, millis(literal, false));
                    Assert.assertEquals(
                            "TIME op=" + op.getName() + " literal=" + literal + " file=[" + lo + "," + hi + "]",
                            couldMatch,
                            reads(rewritten, Variants.ofTime(lo), Variants.ofTime(hi), TemporalReadOptions.DEFAULT));
                    checked++;
                }
            }
        }
        Assert.assertEquals(4 * 6 * RANGES.length, checked);
    }

    // ---------------------------------------------------------------- where it must keep every file

    /**
     * A configured timezone shifts every zoned value on read and the literal is written in that shifted frame, so a
     * zoned bound is compared after converting the literal back to UTC; a wall-clock bound is never shifted. Checked
     * against the parser's own projection ({@link TimestampZoneProjector}) and narrowing, in a fixed-offset zone and two
     * zones with daylight saving, with literals on both sides of every spring-forward gap and fall-back overlap.
     * Pruning must be exact, except where the literal or the millisecond either side of it is a local time a transition
     * skips or repeats: that has no single UTC instant, so only the safe direction (never skip a file that could match)
     * is required there.
     */
    @Test
    public void zonedFileUnderATimezoneIsReadExactlyWhenItCouldHoldAMatch() throws Exception {
        int checked = 0;
        int exact = 0;
        String[] zones = { "Asia/Kolkata", "America/New_York", "Europe/London" };
        String[] locals = { "2026-03-15T09:00:00.123", "2026-03-08T01:59:59.999", "2026-03-08T02:30:00.000",
                "2026-03-08T03:00:00.000", "2026-11-01T00:59:59.999", "2026-11-01T01:30:00.000",
                "2026-11-01T02:00:00.000", "2026-03-29T00:59:59.999", "2026-03-29T01:30:00.000",
                "2026-10-25T01:30:00.000", "2026-10-25T02:00:00.000", "1969-12-31T23:59:59.999" };
        for (String zoneName : zones) {
            ZoneId zone = ZoneId.of(zoneName);
            TemporalReadOptions options = new TemporalReadOptions(true, false, false, false, zone);
            TimestampZoneProjector projector = new TimestampZoneProjector(zone);
            for (String local : locals) {
                long literal = LocalDateTime.parse(local).toInstant(ZoneOffset.UTC).toEpochMilli() * MICROS_PER_MILLI;
                // The widened comparison reaches one millisecond either side of the literal, and an end that a
                // transition skips or repeats has no single UTC instant, so its half is kept rather than pruned on.
                boolean ambiguous = false;
                for (long edge = -1; edge <= 1; edge++) {
                    ambiguous |= zone.getRules()
                            .getValidOffsets(LocalDateTime.parse(local).plusNanos(edge * 1_000_000L)).size() != 1;
                }
                for (FunctionIdentifier op : OPERATORS) {
                    Expression rewritten = rewrittenDatetime(op, literal, options);
                    for (long center : storedCandidates(zone, literal)) {
                        for (long[] r : ZONED_RANGES) {
                            for (boolean nanos : new boolean[] { false, true }) {
                                long lo = center + r[0];
                                long hi = center + r[1];
                                boolean couldMatch = zonedRangeCouldMatch(op, lo, hi, literal, zone, projector);
                                boolean read = nanos
                                        ? reads(rewritten, Variants.ofTimestamptzNanos(lo * 1000),
                                                Variants.ofTimestamptzNanos(hi * 1000), options)
                                        : reads(rewritten, Variants.ofTimestamptz(lo), Variants.ofTimestamptz(hi),
                                                options);
                                String what = zoneName + " " + local + " op=" + op.getName() + " nanos=" + nanos
                                        + " file=[" + lo + "," + hi + "]";
                                if (ambiguous) {
                                    Assert.assertTrue(what, read || !couldMatch);
                                } else {
                                    Assert.assertEquals(what, couldMatch, read);
                                    exact++;
                                }
                                checked++;
                            }
                        }
                    }
                }
            }
        }
        Assert.assertTrue("checked " + checked, checked > 4000);
        Assert.assertTrue("exactly checked " + exact, exact > checked / 2);
    }

    /** A wall-clock value is never shifted, so a timezone does not change how it prunes. */
    @Test
    public void wallClockFileIgnoresTheTimezone() {
        TemporalReadOptions zoned = new TemporalReadOptions(true, false, false, false, ZoneId.of("Asia/Kolkata"));
        long literal = 1773565200123000L;
        Expression gt = rewrittenDatetime(AlgebricksBuiltinFunctions.GT, literal, zoned);
        Assert.assertFalse(
                reads(gt, Variants.ofTimestampntz(literal - 5000), Variants.ofTimestampntz(literal - 1000), zoned));
        Assert.assertTrue(
                reads(gt, Variants.ofTimestampntz(literal - 5000), Variants.ofTimestampntz(literal + 1000), zoned));
    }

    /** {@code variantTemporalStatsPushdown} off: no temporal literal is typed, so no temporal bound prunes. */
    @Test
    public void temporalPruningFlagOffKeepsEveryFile() {
        TemporalReadOptions off = new TemporalReadOptions(false, false, false, false, null);
        long literal = 1773565200123000L;
        Assert.assertTrue(reads(rewrittenDatetime(AlgebricksBuiltinFunctions.GT, literal, off),
                Variants.ofTimestampntz(literal - 5000), Variants.ofTimestampntz(literal - 1000), off));
        Expression date = rewrite(buildComparisonExpression(AlgebricksBuiltinFunctions.EQ, REF, 19723, ATypeTag.DATE),
                IcebergTableFilterEvaluatorFactory.DATE, off);
        Assert.assertTrue(reads(date, Variants.ofDate(1), Variants.ofDate(2), off));
        Expression time =
                rewrite(buildComparisonExpression(AlgebricksBuiltinFunctions.EQ, REF, 43200123000L, ATypeTag.TIME),
                        IcebergTableFilterEvaluatorFactory.TIME, off);
        Assert.assertTrue(reads(time, Variants.ofTime(1000), Variants.ofTime(2000), off));
        // The same file is pruned with the flag on, so the assertions above are not vacuous.
        Assert.assertFalse(reads(rewrittenDatetime(AlgebricksBuiltinFunctions.GT, literal, TemporalReadOptions.DEFAULT),
                Variants.ofTimestampntz(literal - 5000), Variants.ofTimestampntz(literal - 1000),
                TemporalReadOptions.DEFAULT));
    }

    @Test
    public void temporalLiteralIsNotTypedWhenTheCollectionReadsNumbers() {
        long literal = 1773565200123000L;
        long lo = literal - 5000;
        long hi = literal - 1000;
        TemporalReadOptions asLong = new TemporalReadOptions(true, true, false, false, null);
        Assert.assertTrue(reads(rewrittenDatetime(AlgebricksBuiltinFunctions.GT, literal, asLong),
                Variants.ofTimestampntz(lo), Variants.ofTimestampntz(hi), asLong));
        TemporalReadOptions dateAsInt = new TemporalReadOptions(true, false, true, false, null);
        Expression date = rewrite(buildComparisonExpression(AlgebricksBuiltinFunctions.EQ, REF, 19723, ATypeTag.DATE),
                IcebergTableFilterEvaluatorFactory.DATE, dateAsInt);
        Assert.assertTrue(reads(date, Variants.ofDate(1), Variants.ofDate(2), dateAsInt));
        TemporalReadOptions timeAsInt = new TemporalReadOptions(true, false, false, true, null);
        Expression time =
                rewrite(buildComparisonExpression(AlgebricksBuiltinFunctions.EQ, REF, 43200123000L, ATypeTag.TIME),
                        IcebergTableFilterEvaluatorFactory.TIME, timeAsInt);
        Assert.assertTrue(reads(time, Variants.ofTime(1000), Variants.ofTime(2000), timeAsInt));
    }

    /** Without a recorded kind the literal is a bare number, which is never compared with a temporal bound. */
    @Test
    public void unknownOrAmbiguousKindKeepsTheFile() {
        long literal = 1773565200123000L;
        Expression pushed = buildComparisonExpression(AlgebricksBuiltinFunctions.GT, REF, literal, ATypeTag.DATETIME);
        VariantValue lo = Variants.ofTimestampntz(literal - 5000);
        VariantValue hi = Variants.ofTimestampntz(literal - 1000);
        for (String kind : new String[] { null, IcebergTableFilterEvaluatorFactory.AMBIGUOUS,
                IcebergTableFilterEvaluatorFactory.OTHER }) {
            Assert.assertTrue("kind " + kind,
                    reads(rewrite(pushed, kind, TemporalReadOptions.DEFAULT), lo, hi, TemporalReadOptions.DEFAULT));
        }
    }

    /** A date literal never compares with a timestamp bound, nor a datetime literal with a date bound. */
    @Test
    public void temporalFamiliesDoNotCrossCompare() {
        Expression date = rewrite(buildComparisonExpression(AlgebricksBuiltinFunctions.EQ, REF, 19723, ATypeTag.DATE),
                IcebergTableFilterEvaluatorFactory.DATE, TemporalReadOptions.DEFAULT);
        Assert.assertTrue(
                reads(date, Variants.ofTimestampntz(1), Variants.ofTimestampntz(2), TemporalReadOptions.DEFAULT));
        Expression ts =
                rewrittenDatetime(AlgebricksBuiltinFunctions.EQ, 1773565200123000L, TemporalReadOptions.DEFAULT);
        Assert.assertTrue(reads(ts, Variants.ofDate(1), Variants.ofDate(2), TemporalReadOptions.DEFAULT));
        Assert.assertTrue(reads(ts, Variants.of(1L), Variants.of(2L), TemporalReadOptions.DEFAULT));
    }

    /** A literal beyond what nanoseconds since the epoch can hold keeps a nanosecond file rather than wrapping. */
    @Test
    public void nanosecondOverflowKeepsTheFile() {
        long literal = Long.MAX_VALUE / 10 / 1000 * 1000;
        Expression gt = rewrittenDatetime(AlgebricksBuiltinFunctions.GT, literal, TemporalReadOptions.DEFAULT);
        Assert.assertTrue(reads(gt, Variants.ofTimestampntzNanos(0), Variants.ofTimestampntzNanos(1),
                TemporalReadOptions.DEFAULT));
    }

    // ---------------------------------------------------------------- helpers

    /** File ranges in micros around a stored instant: tight ones, and ones reaching across an hour either way. */
    private static final long[][] ZONED_RANGES = { { -2000, -1000 }, { -1000, 1000 }, { 0, 0 }, { 999, 1000 },
            { 1000, 5000 }, { -3_600_000_000L, -1 }, { 1, 3_600_000_000L }, { -3_600_000_000L, 3_600_000_000L } };

    /** Stored instants that read back near the literal: one per offset the zone has at or around that local time. */
    private static long[] storedCandidates(ZoneId zone, long literalMicros) {
        List<Long> centers = new ArrayList<>();
        for (int offsetSeconds : offsetsAround(zone, literalMicros)) {
            centers.add(literalMicros - offsetSeconds * 1_000_000L);
        }
        return centers.stream().distinct().mapToLong(Long::longValue).toArray();
    }

    private static List<Integer> offsetsAround(ZoneId zone, long micros) {
        List<Integer> offsets = new ArrayList<>();
        for (long hours = -26; hours <= 26; hours++) {
            int offset = zone.getRules()
                    .getOffset(java.time.Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L) + hours * 3600))
                    .getTotalSeconds();
            if (!offsets.contains(offset)) {
                offsets.add(offset);
            }
        }
        return offsets;
    }

    /**
     * True if a stored zoned value in {@code [lo, hi]} satisfies the comparison once the parser projects it into the
     * zone and narrows it. The projected value changes only at millisecond edges of the literal's converted instants
     * and at the zone's transitions, so sampling those (and their neighbours) inside the range is exhaustive.
     */
    private static boolean zonedRangeCouldMatch(FunctionIdentifier op, long lo, long hi, long literalMicros,
            ZoneId zone, TimestampZoneProjector projector) throws Exception {
        long literalMillis = millis(literalMicros, false);
        List<Long> samples = new ArrayList<>(List.of(lo, hi));
        for (int offset : offsetsAround(zone, literalMicros)) {
            long base = Math.floorDiv(literalMicros - offset * 1_000_000L, MICROS_PER_MILLI) * MICROS_PER_MILLI;
            for (long k = -3; k <= 3; k++) {
                for (long d = -1; d <= 1; d++) {
                    samples.add(base + k * MICROS_PER_MILLI + d);
                }
            }
        }
        java.time.zone.ZoneOffsetTransition t =
                zone.getRules().nextTransition(java.time.Instant.ofEpochSecond(Math.floorDiv(lo, 1_000_000L) - 1));
        while (t != null && t.getInstant().getEpochSecond() * 1_000_000L <= hi) {
            long at = t.getInstant().getEpochSecond() * 1_000_000L;
            for (long d = -1001; d <= 1001; d += 1000) {
                samples.add(at + d);
            }
            samples.add(at - 1);
            samples.add(at);
            samples.add(at + 1);
            t = zone.getRules().nextTransition(t.getInstant());
        }
        for (long v : samples) {
            if (v >= lo && v <= hi) {
                long display = projector.projectEpochValue(v, TimestampZoneProjector.TimestampUnit.MICROS);
                if (holds(op, millis(display, false), literalMillis)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static Expression rewrittenDatetime(FunctionIdentifier op, long literalMicros,
            TemporalReadOptions options) {
        Expression pushed = buildComparisonExpression(op, REF, literalMicros, ATypeTag.DATETIME);
        Assert.assertNotNull("no expression built for " + op.getName() + " @ " + literalMicros, pushed);
        return rewrite(pushed, IcebergTableFilterEvaluatorFactory.DATETIME, options);
    }

    private static Expression rewrite(Expression pushed, String kind, TemporalReadOptions options) {
        Map<String, List<String>> segments = Map.of(REF, List.of("v", "ts"));
        Map<String, String> kinds = new HashMap<>();
        if (kind != null) {
            kinds.put(REF, kind);
        }
        return VariantPredicateRewriter.rewrite(pushed, SCHEMA, segments, kinds, options);
    }

    private static boolean reads(Expression rewritten, VariantValue lower, VariantValue upper,
            TemporalReadOptions options) {
        Map<Integer, ByteBuffer> lowerBounds = new HashMap<>();
        Map<Integer, ByteBuffer> upperBounds = new HashMap<>();
        lowerBounds.put(VARIANT_FIELD_ID, boundBuffer(lower));
        upperBounds.put(VARIANT_FIELD_ID, boundBuffer(upper));
        Map<Integer, Long> counts = new HashMap<>();
        counts.put(VARIANT_FIELD_ID, 1L);
        DataFile file = DataFiles.builder(PartitionSpec.unpartitioned()).withPath("/f.parquet")
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(1024).withRecordCount(1)
                .withMetrics(new Metrics(1L, null, counts, new HashMap<>(), null, lowerBounds, upperBounds)).build();
        return new VariantBoundsEvaluator(SCHEMA, rewritten, null, options).mightMatch(file);
    }

    /** A manifest variant bound: an object keyed by the normalized path of the sub-field. */
    private static ByteBuffer boundBuffer(VariantValue value) {
        VariantMetadata metadata = Variants.metadata(BOUND_KEY);
        ShreddedObject object = Variants.object(metadata);
        object.put(BOUND_KEY, value);
        return Conversions.toByteBuffer(Types.VariantType.get(), Variant.of(metadata, object));
    }

    /** What the parser does to a stored value before the engine compares it: narrow to milliseconds. */
    private static long millis(long stored, boolean nanos) {
        return MillisecondChronon.narrow(stored, nanos ? TimeUnit.NANOSECONDS : TimeUnit.MICROSECONDS);
    }

    /** True if any stored value in {@code [lo, hi]} satisfies the operator once narrowed to milliseconds. */
    private static boolean rangeCouldMatch(FunctionIdentifier op, long lo, long hi, boolean nanos, long literalMillis) {
        // The narrowed value only changes at millisecond boundaries, so the endpoints plus each boundary inside the
        // range (and the value just below it) cover every distinct engine value in the range.
        long unit = nanos ? MICROS_PER_MILLI * 1000L : MICROS_PER_MILLI;
        List<Long> values = new ArrayList<>(List.of(lo, hi));
        for (long b = Math.floorDiv(lo, unit) * unit; b <= hi + unit; b += unit) {
            if (b >= lo && b <= hi) {
                values.add(b);
            }
            if (b - 1 >= lo && b - 1 <= hi) {
                values.add(b - 1);
            }
            if (b + 1 >= lo && b + 1 <= hi) {
                values.add(b + 1);
            }
        }
        for (long v : values) {
            if (holds(op, millis(v, nanos), literalMillis)) {
                return true;
            }
        }
        return false;
    }

    private static boolean holds(FunctionIdentifier op, long stored, long literal) {
        if (op.equals(AlgebricksBuiltinFunctions.EQ)) {
            return stored == literal;
        } else if (op.equals(AlgebricksBuiltinFunctions.NEQ)) {
            return stored != literal;
        } else if (op.equals(AlgebricksBuiltinFunctions.LT)) {
            return stored < literal;
        } else if (op.equals(AlgebricksBuiltinFunctions.LE)) {
            return stored <= literal;
        } else if (op.equals(AlgebricksBuiltinFunctions.GT)) {
            return stored > literal;
        } else if (op.equals(AlgebricksBuiltinFunctions.GE)) {
            return stored >= literal;
        }
        throw new IllegalArgumentException(op.getName());
    }
}
