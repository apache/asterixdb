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

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;

import org.apache.asterix.common.config.CompilerProperties;
import org.apache.asterix.external.util.ExternalDataConstants;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.utils.ProjectionFiltrationTypeUtil;
import org.apache.asterix.runtime.projection.ExternalDatasetProjectionFiltrationInfo;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.variants.ShreddedObject;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.VariantValue;
import org.apache.iceberg.variants.Variants;
import org.apache.parquet.schema.Type;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * The per-row WHERE filter of the Iceberg reader, on real tables read with the residuals Iceberg's scan planning gives,
 * through the standard read path and, for a shredded VARIANT column, the variant-pruned one. Every test checks that no
 * row the AsterixDB WHERE would keep is dropped (the oracle below follows AsterixDB: a comparison with null is not
 * true, -0.0 = 0.0, strings by UTF-16 unit, and != between incomparable types is true), and, where the two semantics
 * agree, that the filter drops exactly the other rows. Literals have the Java types IcebergTableFilterBuilder gives
 * them: a date is an int of days, a timestamp a long of microseconds.
 */
public class IcebergWhereRowFilterTest {

    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "q", Types.IntegerType.get()),
            Types.NestedField.optional(3, "x", Types.DoubleType.get()),
            Types.NestedField.optional(4, "s", Types.StringType.get()),
            Types.NestedField.optional(5, "d", Types.DateType.get()),
            Types.NestedField.optional(6, "t", Types.TimestampType.withoutZone()));
    private static final String EMOJI = "\uD83D\uDE00"; // U+1F600: code point above U+FFFD, UTF-16 unit below it
    private static final double[] XS = { 1.5, -0.0, 0.0, Double.NaN, 7.25, -3.0 };
    private static final String[] SS = { "apple", "melon", EMOJI, "\uFFFD", "zebra", "Apfel" };
    private static final Set<Integer> DELETED = Set.of(4, 13);
    private static final int ROWS = 40;
    private static final int VARIANT_ROWS = 20;
    private static final LocalDateTime T0 = LocalDateTime.of(2020, 1, 1, 0, 0);

    private File warehouse;
    private Table table;

    @Before
    public void createTable() throws Exception {
        warehouse = Files.createTempDirectory("iceberg-where-row-filter").toFile();
        table = new HadoopTables(new Configuration()).create(SCHEMA, PartitionSpec.unpartitioned(),
                Map.of(TableProperties.FORMAT_VERSION, "2"), warehouse.toString());
        table.newAppend().appendFile(writeDataFile(0, 0, ROWS / 2)).commit();
        table.newAppend().appendFile(writeDataFile(1, ROWS / 2, ROWS)).commit();
        table.newRowDelta().addDeletes(writeEqualityDelete()).commit();
    }

    @After
    public void deleteWarehouse() throws Exception {
        FileUtils.deleteDirectory(warehouse);
    }

    // ---- the data: every fifth row has nulls; the rest cycle through the values above ----

    private static Integer q(int id) {
        return id % 5 == 0 ? null : id % 10;
    }

    private static Double x(int id) {
        return id % 5 == 0 ? null : XS[id % XS.length];
    }

    private static String s(int id) {
        return id % 5 == 0 ? null : SS[id % SS.length];
    }

    private static LocalDate d(int id) {
        return id % 5 == 0 ? null : LocalDate.of(2019, 12, 25).plusDays(id * 7 % 30); // spread over both files
    }

    private static LocalDateTime t(int id) {
        return id % 5 == 0 ? null : T0.plusMinutes(id * 37L % 300); // spread over both files
    }

    private static long micros(LocalDateTime t) {
        return t.toEpochSecond(ZoneOffset.UTC) * 1_000_000L;
    }

    // ---- the tests ----

    @Test
    public void integerComparisonDropsExactlyTheNonMatchingRows() throws Exception {
        // q < 5: a null q is kept by Iceberg (nulls first) and dropped by AsterixDB; the SELECT above drops it
        Result r = read(Expressions.lessThan("q", 5), id -> q(id) != null && q(id) < 5);
        r.assertNeverDropsWhatTheWhereKeeps();
        r.assertEvaluatedAll();
        Assert.assertEquals("the residual Iceberg plans must bind to the record", 0, r.rowFilter.tasksNotBound());
        Assert.assertEquals(0, r.rowFilter.tasksGuarded());
        Assert.assertEquals("only the null rows are left for the SELECT", r.where.size() + nullRows(), r.kept.size());
        Assert.assertTrue(r.rowFilter.dropped() > 0);
    }

    @Test
    public void notAndNullsAreSafe() throws Exception {
        // NOT(q > 5): Iceberg keeps null q (NOT false), AsterixDB drops it (NOT null is null)
        Result r = read(Expressions.not(Expressions.greaterThan("q", 5)), id -> q(id) != null && !(q(id) > 5));
        r.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertTrue(r.rowFilter.dropped() > 0);
        // q > 5: null dropped by both
        Result g = read(Expressions.greaterThan("q", 5), id -> q(id) != null && q(id) > 5);
        g.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(g.where, g.kept);
    }

    @Test
    public void inIsNullNotNullStartsWithAndOr() throws Exception {
        Result in = read(Expressions.in("q", 1, 2, 3), id -> q(id) != null && q(id) >= 1 && q(id) <= 3);
        in.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(in.where, in.kept);

        Result isNull = read(Expressions.isNull("s"), id -> s(id) == null);
        isNull.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(isNull.where, isNull.kept);

        Result notNull = read(Expressions.notNull("s"), id -> s(id) != null);
        notNull.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(notNull.where, notNull.kept);

        Result prefix = read(Expressions.startsWith("s", "ap"), id -> s(id) != null && s(id).startsWith("ap"));
        prefix.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(prefix.where, prefix.kept);

        Result or = read(
                Expressions.or(Expressions.equal("q", 1),
                        Expressions.and(Expressions.greaterThan("q", 7), Expressions.startsWith("s", "z"))),
                id -> q(id) != null && (q(id) == 1 || q(id) > 7 && s(id) != null && s(id).startsWith("z")));
        or.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(or.where, or.kept);
    }

    @Test
    public void datesAreComparedAsDates() throws Exception {
        LocalDate cut = LocalDate.of(2020, 1, 10);
        Result r = read(Expressions.lessThan("d", (int) cut.toEpochDay()), id -> d(id) != null && d(id).isBefore(cut));
        r.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, r.rowFilter.tasksNotBound());
        Assert.assertEquals(r.where.size() + nullRows(), r.kept.size());
        Assert.assertTrue(r.rowFilter.dropped() > 0);
    }

    @Test
    public void timestampsAreComparedAsTimestamps() throws Exception {
        LocalDateTime cut = T0.plusMinutes(150);
        Result r = read(Expressions.lessThan("t", micros(cut)), id -> t(id) != null && t(id).isBefore(cut));
        r.assertNeverDropsWhatTheWhereKeeps();
        r.assertEvaluatedAll();
        Assert.assertEquals(r.where.size() + nullRows(), r.kept.size());
        Assert.assertTrue(r.rowFilter.dropped() > 0);
        // the millisecond widening IcebergTableFilterBuilder gives datetime = literal
        Result eq = read(Expressions.and(Expressions.greaterThanOrEqual("t", micros(cut)),
                Expressions.lessThan("t", micros(cut) + 1000)), id -> t(id) != null && t(id).equals(cut));
        eq.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(eq.where, eq.kept);
    }

    @Test
    public void inequalitiesAreLeftToTheSelectExceptOnStringsAndBooleans() throws Exception {
        // d != 18271 (an int, or a date of 2020-01-10: the pushed literal does not say which): AsterixDB keeps every
        // non-null row when the literal was an int, since a date and an int are incomparable and != is then true
        int day = (int) LocalDate.of(2020, 1, 10).toEpochDay();
        Result date = read(Expressions.notEqual("d", day), id -> d(id) != null);
        date.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, date.rowFilter.dropped());
        Assert.assertEquals(2, date.rowFilter.tasksGuardedAway());
        // NOT (d = "2020-01-10"), a string literal Iceberg converts to a date
        Result notEq = read(Expressions.not(Expressions.equal("d", "2020-01-10")), id -> d(id) != null);
        notEq.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, notEq.rowFilter.dropped());
        // q != 3: the same holds for numbers, which a date or datetime literal converts to
        Result number = read(Expressions.notEqual("q", 3), id -> q(id) != null && q(id) != 3);
        number.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, number.rowFilter.dropped());
        // s != "apple": only a string converts to a string column, so the inequality is evaluated
        Result string = read(Expressions.notEqual("s", "apple"), id -> s(id) != null && !s(id).equals("apple"));
        string.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, string.rowFilter.tasksGuarded());
        Assert.assertTrue(string.rowFilter.dropped() > 0);
        // d = 18271 is evaluated: for incomparable values AsterixDB's = is false, so the WHERE drops the row anyway
        Result eq = read(Expressions.equal("d", day), id -> d(id) != null && d(id).toEpochDay() == day);
        eq.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(eq.where, eq.kept);
    }

    @Test
    public void onlyStringsConvertToStringsAndOnlyBooleansToBooleans() {
        // the inequality rule of IcebergWhereRowFilter.needsGuard relies on these conversions failing
        for (Literal<?> literal : List.of(Literal.of(5), Literal.of(5L), Literal.of(1.5f), Literal.of(1.5d),
                Literal.of(true))) {
            Assert.assertNull(literal + " to string", literal.to(Types.StringType.get()));
        }
        for (Literal<?> literal : List.of(Literal.of(5), Literal.of(5L), Literal.of(1.5f), Literal.of(1.5d),
                Literal.of("true"))) {
            Assert.assertNull(literal + " to boolean", literal.to(Types.BooleanType.get()));
        }
    }

    @Test
    public void doublesAgreeAwayFromZeroNaNIncluded() throws Exception {
        // AsterixDB compares doubles with Double.compare (NaN above everything), as Iceberg does
        Result gt = read(Expressions.greaterThan("x", 1.0), id -> x(id) != null && Double.compare(x(id), 1.0) > 0);
        gt.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(gt.where, gt.kept);
        Assert.assertEquals(0, gt.rowFilter.tasksGuarded());
        Result eq = read(Expressions.equal("x", 1.5), id -> x(id) != null && x(id) == 1.5);
        eq.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(eq.where, eq.kept);
    }

    @Test
    public void aFloatingPointZeroIsLeftToTheSelect() throws Exception {
        // AsterixDB: -0.0 >= 0.0 and -0.0 = 0.0 are true; Iceberg's evaluator would drop the -0.0 rows
        Result ge = read(Expressions.greaterThanOrEqual("x", 0.0), id -> x(id) != null && x(id) >= 0.0);
        ge.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, ge.rowFilter.dropped());
        Assert.assertEquals(2, ge.rowFilter.tasksGuarded());
        Assert.assertEquals("nothing else is left to evaluate", 2, ge.rowFilter.tasksGuardedAway());
        Assert.assertEquals(0, ge.rowFilter.tasksNoFilter());
        Result eq = read(Expressions.equal("x", 0.0), id -> x(id) != null && x(id) == 0.0);
        eq.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, eq.rowFilter.dropped());
        Result in = read(Expressions.in("x", 0.0, 7.25), id -> x(id) != null && (x(id) == 0.0 || x(id) == 7.25));
        in.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, in.rowFilter.dropped());
    }

    @Test
    public void stringOrderIsTestedOnlyWhereBothOrdersAgree() throws Exception {
        // literal below U+D800: both orders agree, the emoji and U+FFFD rows are dropped by both
        Result lt = read(Expressions.lessThan("s", "m"), id -> s(id) != null && utf16Compare(s(id), "m") < 0);
        lt.assertNeverDropsWhatTheWhereKeeps();
        lt.assertEvaluatedAll();
        Assert.assertEquals("null rows are left for the SELECT", lt.where.size() + nullRows(), lt.kept.size());
        Assert.assertEquals(0, lt.rowFilter.tasksGuarded());
        // literal U+FFFD: AsterixDB keeps the emoji row (unit D83D < FFFD), Iceberg (code point 1F600) would drop it
        Result unsafe =
                read(Expressions.lessThan("s", "\uFFFD"), id -> s(id) != null && utf16Compare(s(id), "\uFFFD") < 0);
        unsafe.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertTrue(unsafe.where.stream().anyMatch(id -> EMOJI.equals(s(id))));
        Assert.assertTrue(unsafe.rowFilter.tasksGuarded() > 0);
        // the same under NOT: NOT(s >= U+FFFD)
        Result notUnsafe = read(Expressions.not(Expressions.greaterThanOrEqual("s", "\uFFFD")),
                id -> s(id) != null && utf16Compare(s(id), "\uFFFD") < 0);
        notUnsafe.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, notUnsafe.rowFilter.dropped());
        // an unsafe term inside AND: the other term is still tested
        Result and = read(Expressions.and(Expressions.lessThan("s", "\uFFFD"), Expressions.lessThan("q", 3)),
                id -> s(id) != null && utf16Compare(s(id), "\uFFFD") < 0 && q(id) != null && q(id) < 3);
        and.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertTrue(and.rowFilter.dropped() > 0);
    }

    @Test
    public void deletedRowsAreGoneBeforeTheTest() throws Exception {
        Result r = read(Expressions.lessThan("q", 100), id -> q(id) != null);
        for (int id : DELETED) {
            Assert.assertFalse(r.kept.contains(id));
        }
        Assert.assertEquals("only live rows reach the filter", ROWS - DELETED.size(), r.rowFilter.tested());
        Assert.assertEquals(0, r.rowFilter.dropped());
    }

    @Test
    public void guardRewrites() {
        Types.StructType st = SCHEMA.asStruct();
        MutableInt g = new MutableInt();
        Assert.assertEquals(Expression.Operation.TRUE,
                IcebergWhereRowFilter.guard(Expressions.lessThan("s", "\uFFFD"), true, g, st).op());
        Assert.assertEquals(Expression.Operation.TRUE,
                IcebergWhereRowFilter.guard(Expressions.not(Expressions.lessThan("s", "\uFFFD")), true, g, st).op());
        Assert.assertEquals(Expression.Operation.TRUE,
                IcebergWhereRowFilter.guard(Expressions.equal("x", -0.0), true, g, st).op());
        Assert.assertEquals(3, g.intValue());
        // not guarded: a safe string literal, string equality, a zero on an integer column, a non-zero double
        Assert.assertEquals(Expression.Operation.LT,
                IcebergWhereRowFilter.guard(Expressions.lessThan("s", "m"), true, g, st).op());
        Assert.assertEquals(Expression.Operation.EQ,
                IcebergWhereRowFilter.guard(Expressions.equal("s", "\uFFFD"), true, g, st).op());
        Assert.assertEquals(Expression.Operation.LT,
                IcebergWhereRowFilter.guard(Expressions.lessThan("q", 0), true, g, st).op());
        Assert.assertEquals(Expression.Operation.GT,
                IcebergWhereRowFilter.guard(Expressions.greaterThan("x", 0.5), true, g, st).op());
        Assert.assertEquals(3, g.intValue());
        // an inequality on a non-string column: != is guarded, = only under an odd number of NOTs
        Assert.assertEquals(Expression.Operation.TRUE,
                IcebergWhereRowFilter.guard(Expressions.notEqual("q", 3), true, g, st).op());
        Assert.assertEquals(Expression.Operation.EQ,
                IcebergWhereRowFilter.guard(Expressions.equal("q", 3), true, g, st).op());
        Assert.assertEquals(Expression.Operation.TRUE,
                IcebergWhereRowFilter.guard(Expressions.not(Expressions.equal("q", 3)), true, g, st).op());
        Assert.assertEquals(Expression.Operation.NOT_EQ,
                IcebergWhereRowFilter.guard(Expressions.notEqual("s", "apple"), true, g, st).op());
        Assert.assertEquals(5, g.intValue());
        // a float literal that binding rounds to zero is a zero
        Types.StructType withFloat = Types.StructType.of(Types.NestedField.optional(1, "f", Types.FloatType.get()));
        Assert.assertEquals(Expression.Operation.TRUE,
                IcebergWhereRowFilter.guard(Expressions.lessThan("f", 1e-50), true, g, withFloat).op());
        // a nested column is found by its dotted name
        Types.StructType nested = Types.StructType.of(Types.NestedField.optional(1, "a",
                Types.StructType.of(Types.NestedField.optional(2, "z", Types.DoubleType.get()))));
        Assert.assertEquals(Expression.Operation.TRUE,
                IcebergWhereRowFilter.guard(Expressions.equal("a.z", 0.0), true, g, nested).op());
        Assert.assertEquals(Expression.Operation.LT,
                IcebergWhereRowFilter.guard(Expressions.lessThan("a.z", 2.0), true, g, nested).op());
        // an unsafe term inside AND keeps the other term; under NOT inside OR it becomes false, not true
        Expression and = IcebergWhereRowFilter
                .guard(Expressions.and(Expressions.lessThan("s", "\uFFFD"), Expressions.lessThan("q", 3)), true, g, st);
        Assert.assertEquals(Expression.Operation.LT, and.op());
        Expression notOr = IcebergWhereRowFilter.guard(
                Expressions.not(Expressions.or(Expressions.lessThan("s", "\uFFFD"), Expressions.lessThan("q", 3))),
                true, g, st);
        Assert.assertEquals("NOT(false OR q < 3)", Expression.Operation.NOT, notOr.op());
    }

    @Test
    public void anUnbindableFilterTestsNothing() throws Exception {
        IcebergWhereRowFilter rowFilter = new IcebergWhereRowFilter();
        Set<Integer> kept = new TreeSet<>();
        for (FileScanTask task : plan(Expressions.alwaysTrue())) {
            try (CloseableIterable<Record> rows =
                    rowFilter.apply(rowFilter.filterFor(Expressions.lessThan("nope", 1)), open(task))) {
                rows.forEach(r -> kept.add((Integer) r.getField("id")));
            }
        }
        Assert.assertEquals(ROWS - DELETED.size(), kept.size());
        Assert.assertEquals(2, rowFilter.tasksNotBound());
        Assert.assertEquals(0, rowFilter.tested());
    }

    @Test
    public void noWhereMeansNoWrap() throws Exception {
        IcebergWhereRowFilter rowFilter = new IcebergWhereRowFilter();
        for (FileScanTask task : plan(Expressions.alwaysTrue())) {
            try (CloseableIterable<Record> rows = open(task)) {
                Assert.assertSame(rows, rowFilter.apply(rowFilter.filterFor(task.residual()), rows));
            }
        }
        Assert.assertEquals(2, rowFilter.tasksNoFilter());
    }

    @Test
    public void theReaderWithTheSettingOnDropsTheFailingRows() throws Exception {
        Set<Integer> kept = readThroughReader(table, Expressions.lessThan("q", 5), true);
        Set<Integer> expected = new TreeSet<>();
        for (int id = 0; id < ROWS; id++) {
            if (!DELETED.contains(id) && (q(id) == null || q(id) < 5)) {
                expected.add(id);
            }
        }
        Assert.assertEquals("Iceberg keeps q < 5 and the null rows (the SELECT drops those)", expected, kept);
    }

    @Test
    public void theReaderWithTheSettingOffReadsEveryRow() throws Exception {
        Set<Integer> kept = readThroughReader(table, Expressions.lessThan("q", 5), false);
        Assert.assertEquals(ROWS - DELETED.size(), kept.size());
    }

    @Test
    public void theStandardReadWithoutDeletesIsFilteredToo() throws Exception {
        Table noDeletes = new HadoopTables(new Configuration()).create(SCHEMA, PartitionSpec.unpartitioned(),
                Map.of(TableProperties.FORMAT_VERSION, "2"), new File(warehouse, "no-deletes").toString());
        noDeletes.newAppend().appendFile(writeDataFile(new File(warehouse, "data/no-deletes.parquet"), allIds(),
                PartitionSpec.unpartitioned(), null)).commit();
        Set<Integer> expected = new TreeSet<>();
        for (int id = 0; id < ROWS; id++) {
            if (q(id) == null || q(id) < 5) {
                expected.add(id);
            }
        }
        Assert.assertEquals(expected, readThroughReader(noDeletes, Expressions.lessThan("q", 5), true));
    }

    @Test
    public void aFilterThePartitionSettlesIsNotEvaluated() throws Exception {
        // partitioned by q: for q < 5 the partition q=1 settles the whole filter, so its residual is true
        PartitionSpec byQ = PartitionSpec.builderFor(SCHEMA).identity("q").build();
        Table partitioned = new HadoopTables(new Configuration()).create(SCHEMA, byQ,
                Map.of(TableProperties.FORMAT_VERSION, "2"), new File(warehouse, "partitioned").toString());
        for (int value : new int[] { 1, 7 }) {
            List<Integer> ids = new ArrayList<>();
            for (int id = 0; id < ROWS; id++) {
                if (q(id) != null && q(id) == value) {
                    ids.add(id);
                }
            }
            partitioned.newAppend()
                    .appendFile(
                            writeDataFile(new File(warehouse, "data/q-" + value + ".parquet"), ids, byQ, "q=" + value))
                    .commit();
        }
        List<FileScanTask> tasks = new ArrayList<>();
        try (CloseableIterable<FileScanTask> planned =
                partitioned.newScan().filter(Expressions.lessThan("q", 5)).planFiles()) {
            planned.forEach(tasks::add);
        }
        Assert.assertEquals("the partition q=7 is pruned", 1, tasks.size());
        IcebergWhereRowFilter rowFilter = new IcebergWhereRowFilter();
        Assert.assertNull(rowFilter.filterFor(tasks.get(0).residual()));
        Assert.assertEquals(1, rowFilter.tasksNoFilter());
        Assert.assertEquals(Set.of(1, 11, 21, 31), readThroughReader(partitioned, Expressions.lessThan("q", 5), true));
    }

    @Test
    public void theVariantPrunedReadIsFilteredToo() throws Exception {
        // a table with a shredded VARIANT column, read with only v.x requested, takes the variant-pruned read path
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "q", Types.IntegerType.get()),
                Types.NestedField.optional(3, "v", Types.VariantType.get()));
        File location = new File(warehouse, "variant");
        Table variantTable = new HadoopTables(new Configuration()).create(schema, PartitionSpec.unpartitioned(),
                Map.of(TableProperties.FORMAT_VERSION, "3"), location.toString());
        variantTable.newAppend().appendFile(writeVariantDataFile(schema, new File(location, "data/v.parquet")))
                .commit();

        ARecordType requested =
                ProjectionFiltrationTypeUtil.getRecordType(List.of(List.of("id"), List.of("q"), List.of("v", "x")));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        ExternalDatasetProjectionFiltrationInfo.writeTypeField(requested, new DataOutputStream(bytes));
        Map<String, String> configuration = new HashMap<>();
        configuration.put(ExternalDataConstants.KEY_REQUESTED_FIELDS,
                Base64.getEncoder().encodeToString(bytes.toByteArray()));
        configuration.put(CompilerProperties.COMPILER_ICEBERG_ROWFILTER_KEY, Boolean.TRUE.toString());

        List<FileScanTask> tasks = new ArrayList<>();
        try (CloseableIterable<FileScanTask> planned =
                variantTable.newScan().filter(Expressions.lessThan("q", 5)).planFiles()) {
            planned.forEach(tasks::add);
        }
        IcebergFileRecordReader reader = new IcebergFileRecordReader(tasks, schema, schema,
                IcebergFileIoDescriptor.capture(variantTable.io()), null, configuration, null);
        Set<Integer> ids = new TreeSet<>();
        try {
            while (reader.hasNext()) {
                Record row = reader.next().get();
                VariantValue object = ((Variant) row.getField("v")).value();
                Assert.assertNull("big must be pruned, so the pruned read was taken", object.asObject().get("big"));
                ids.add((Integer) row.getField("id"));
            }
        } finally {
            reader.close();
        }
        Set<Integer> expected = new TreeSet<>();
        for (int id = 0; id < VARIANT_ROWS; id++) {
            if (q(id) == null || q(id) < 5) {
                expected.add(id);
            }
        }
        Assert.assertEquals(expected, ids);
    }

    private static Set<Integer> readThroughReader(Table from, Expression filter, boolean rowFilterEnabled)
            throws Exception {
        List<FileScanTask> tasks = new ArrayList<>();
        try (CloseableIterable<FileScanTask> planned = from.newScan().filter(filter).planFiles()) {
            planned.forEach(tasks::add);
        }
        IcebergFileIoDescriptor io = IcebergFileIoDescriptor.capture(from.io());
        Assert.assertNotNull("the local FileIO must be shippable", io);
        Map<String, String> configuration = new HashMap<>();
        configuration.put(CompilerProperties.COMPILER_ICEBERG_ROWFILTER_KEY, Boolean.toString(rowFilterEnabled));
        IcebergFileRecordReader reader =
                new IcebergFileRecordReader(tasks, SCHEMA, SCHEMA, io, null, configuration, null);
        Set<Integer> ids = new TreeSet<>();
        try {
            while (reader.hasNext()) {
                ids.add((Integer) reader.next().get().getField("id"));
            }
        } finally {
            reader.close();
        }
        return ids;
    }

    // ---- helpers ----

    private final class Result {
        final IcebergWhereRowFilter rowFilter = new IcebergWhereRowFilter();
        final Set<Integer> kept = new TreeSet<>();
        final Set<Integer> where = new TreeSet<>();

        void assertNeverDropsWhatTheWhereKeeps() {
            Set<Integer> missing = new TreeSet<>(where);
            missing.removeAll(kept);
            Assert.assertTrue("rows the WHERE keeps were dropped: " + missing, missing.isEmpty());
        }

        /** Every live row reached the evaluator (the filter was not left wholly to the SELECT). */
        void assertEvaluatedAll() {
            Assert.assertEquals("tested = live rows read", ROWS - DELETED.size(), rowFilter.tested());
        }
    }

    private Result read(Expression filter, Predicate<Integer> asterixWhere) throws Exception {
        Result r = new Result();
        for (FileScanTask task : plan(filter)) {
            try (CloseableIterable<Record> rows =
                    r.rowFilter.apply(r.rowFilter.filterFor(task.residual()), open(task))) {
                rows.forEach(row -> r.kept.add((Integer) row.getField("id")));
            }
        }
        for (int id = 0; id < ROWS; id++) {
            if (!DELETED.contains(id) && asterixWhere.test(id)) {
                r.where.add(id);
            }
        }
        return r;
    }

    private List<FileScanTask> plan(Expression filter) throws Exception {
        List<FileScanTask> tasks = new ArrayList<>();
        // the data is spread so that no file is pruned and every live row reaches the filter
        try (CloseableIterable<FileScanTask> planned = table.newScan().filter(filter).planFiles()) {
            planned.forEach(tasks::add);
        }
        Assert.assertEquals("both files must be planned for " + filter, 2, tasks.size());
        return tasks;
    }

    private CloseableIterable<Record> open(FileScanTask task) {
        InputFile inFile = table.io().newInputFile(task.file().location(), task.file().fileSizeInBytes());
        return IcebergFileRecordReader.openStandardRead(table.io(), inFile, task, SCHEMA, SCHEMA, null);
    }

    private static int nullRows() {
        int n = 0;
        for (int id = 0; id < ROWS; id++) {
            if (id % 5 == 0 && !DELETED.contains(id)) {
                n++;
            }
        }
        return n;
    }

    /** AsterixDB's string order: Java chars (UTF-16 units), as UTF8StringUtil.compareTo. */
    private static int utf16Compare(String a, String b) {
        return a.compareTo(b);
    }

    /** Writes rows {@code { id, q(id), v: { x: id, big: <padding> } }}, with v shredded on x and big. */
    private static DataFile writeVariantDataFile(Schema schema, File file) throws Exception {
        VariantMetadata metadata = Variants.metadata("big", "x");
        Variant[] values = new Variant[VARIANT_ROWS];
        for (int id = 0; id < VARIANT_ROWS; id++) {
            ShreddedObject object = Variants.object(metadata);
            object.put("x", Variants.of(id));
            object.put("big", Variants.of(("padding-" + id).repeat(20)));
            values[id] = Variant.of(metadata, object);
        }
        Method toParquetSchema = Class.forName("org.apache.iceberg.parquet.ParquetVariantUtil")
                .getDeclaredMethod("toParquetSchema", VariantValue.class);
        toParquetSchema.setAccessible(true);
        Type typedValue = (Type) toParquetSchema.invoke(null, values[0].value());
        Assert.assertTrue(file.getParentFile().mkdirs() || file.getParentFile().exists());
        FileAppender<Record> appender = Parquet.write(org.apache.iceberg.Files.localOutput(file)).schema(schema)
                .createWriterFunc(GenericParquetWriter::create).variantShreddingFunc((fieldId, name) -> typedValue)
                .build();
        try (FileAppender<Record> writer = appender) {
            for (int id = 0; id < VARIANT_ROWS; id++) {
                Record row = GenericRecord.create(schema);
                row.setField("id", id);
                row.setField("q", q(id));
                row.setField("v", values[id]);
                writer.add(row);
            }
        }
        return DataFiles.builder(PartitionSpec.unpartitioned()).withInputFile(org.apache.iceberg.Files.localInput(file))
                .withMetrics(appender.metrics()).withFormat(FileFormat.PARQUET).build();
    }

    private DataFile writeDataFile(int index, int from, int to) throws Exception {
        List<Integer> ids = new ArrayList<>();
        for (int id = from; id < to; id++) {
            ids.add(id);
        }
        return writeDataFile(new File(warehouse, "data/part-" + index + ".parquet"), ids, PartitionSpec.unpartitioned(),
                null);
    }

    private static List<Integer> allIds() {
        List<Integer> ids = new ArrayList<>();
        for (int id = 0; id < ROWS; id++) {
            ids.add(id);
        }
        return ids;
    }

    /** Writes the rows of {@code ids}, in partition {@code partitionPath} of {@code spec} (null: unpartitioned). */
    private static DataFile writeDataFile(File file, List<Integer> ids, PartitionSpec spec, String partitionPath)
            throws Exception {
        Assert.assertTrue(file.getParentFile().mkdirs() || file.getParentFile().exists());
        FileAppender<Record> appender = Parquet.write(org.apache.iceberg.Files.localOutput(file)).schema(SCHEMA)
                .createWriterFunc(GenericParquetWriter::create).build();
        GenericRecord template = GenericRecord.create(SCHEMA);
        try (FileAppender<Record> writer = appender) {
            for (int id : ids) {
                Record rec = template.copy();
                rec.setField("id", id);
                rec.setField("q", q(id));
                rec.setField("x", x(id));
                rec.setField("s", s(id));
                rec.setField("d", d(id));
                rec.setField("t", t(id));
                writer.add(rec);
            }
        }
        DataFiles.Builder builder = DataFiles.builder(spec).withInputFile(org.apache.iceberg.Files.localInput(file))
                .withMetrics(appender.metrics()).withFormat(FileFormat.PARQUET);
        if (partitionPath != null) {
            builder.withPartitionPath(partitionPath);
        }
        return builder.build();
    }

    private DeleteFile writeEqualityDelete() throws Exception {
        Schema deleteSchema = SCHEMA.select("id");
        File file = new File(warehouse, "data/eq-delete.parquet");
        EqualityDeleteWriter<Record> writer = Parquet.writeDeletes(org.apache.iceberg.Files.localOutput(file))
                .forTable(table).rowSchema(deleteSchema).createWriterFunc(GenericParquetWriter::create)
                .equalityFieldIds(Collections.singletonList(SCHEMA.findField("id").fieldId())).overwrite()
                .buildEqualityWriter();
        GenericRecord template = GenericRecord.create(deleteSchema);
        try (EqualityDeleteWriter<Record> open = writer) {
            for (int id : DELETED) {
                Record row = template.copy();
                row.setField("id", id);
                open.write(row);
            }
        }
        return writer.toDeleteFile();
    }
}
