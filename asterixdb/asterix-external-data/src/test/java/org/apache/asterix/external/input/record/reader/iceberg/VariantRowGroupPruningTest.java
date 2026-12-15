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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.file.Files;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.IntFunction;

import org.apache.asterix.external.util.iceberg.TemporalReadOptions;
import org.apache.asterix.external.util.iceberg.VariantBoundsEvaluator;
import org.apache.asterix.external.util.iceberg.VariantProjectionPlan;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.utils.ProjectionFiltrationTypeUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.variants.ShreddedObject;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.VariantObject;
import org.apache.iceberg.variants.VariantValue;
import org.apache.iceberg.variants.Variants;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Row-group skipping on the statistics of shredded {@code VARIANT} sub-fields, through the same composition the reader
 * drives ({@link IcebergFileRecordReader#openPrunedReadIfEligible}). Every test checks the two things that matter: no
 * row that matches is lost, and row groups that cannot match are actually skipped.
 */
public class VariantRowGroupPruningTest {

    private static final String V = "v";
    private static final int ROWS = 20_000;
    private static final int PER_BUCKET = 1_000;
    private static final int ROW_GROUP_BYTES = 16 * 1024;
    private static final int MISTYPED_ID = 15_500;
    private static final int ABSENT_ID = 12_500;
    private static final int NULL_ID = 15_500;
    private static final int NAN_ID = 15_500;
    private static final long[] DELETED_POSITIONS = { 3_000, 3_001, 3_999, 17_000 };

    private static final List<File> TEMP_DIRS = new ArrayList<>();

    private static Table sorted;
    private static Table rising;
    private static Table mistyped;
    private static Table bucketInResidual;
    private static Table withDeletes;
    private static Table variantNull;
    private static Table nested;
    private static Table withoutIds;
    private static Table doubles;

    private static Schema schema() {
        return new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, V, Types.VariantType.get()));
    }

    /** Sorted by bucket, so each row group holds one narrow bucket and name range. */
    private static String name(int id) {
        return "k" + (char) ('a' + id / PER_BUCKET) + "-" + String.format("%06d", id);
    }

    @BeforeClass
    public static void setup() throws Exception {
        VariantMetadata meta = Variants.metadata("bucket", "name", "pad");
        Random random = new Random(11);

        sorted = createTable("sorted");
        sorted.newAppend().appendFile(write(sorted, meta, shreddedAs(meta, true),
                id -> row(meta, Variants.of(id / PER_BUCKET), id, random))).commit();

        // bucket = id: every row group holds a range of buckets, so a literal can fall strictly inside one.
        rising = createTable("rising");
        rising.newAppend()
                .appendFile(write(rising, meta, shreddedAs(meta, true), id -> row(meta, Variants.of(id), id, random)))
                .commit();

        // One row group holds a bucket of another type (a double equal to 3) and so must never be skipped for
        // bucket = 3; another holds a row without the field, which matches nothing and must not block skipping.
        mistyped = createTable("mistyped");
        mistyped.newAppend().appendFile(write(mistyped, meta, shreddedAs(meta, true), id -> {
            if (id == MISTYPED_ID) {
                return row(meta, Variants.of(3.0d), id, random);
            }
            if (id == ABSENT_ID) {
                return row(meta, null, id, random);
            }
            return row(meta, Variants.of(id / PER_BUCKET), id, random);
        })).commit();

        // bucket is not shredded here: it lives in the residual value, which has no statistics to skip on.
        bucketInResidual = createTable("residual");
        bucketInResidual.newAppend().appendFile(write(bucketInResidual, meta, shreddedAs(meta, false),
                id -> row(meta, Variants.of(id / PER_BUCKET), id, random))).commit();

        // One row group holds a VARIANT null for bucket, which is stored in bucket's value column like a mistyped value.
        variantNull = createTable("null");
        variantNull.newAppend().appendFile(write(variantNull, meta, shreddedAs(meta, true),
                id -> row(meta, id == NULL_ID ? Variants.ofNull() : Variants.of(id / PER_BUCKET), id, random)))
                .commit();

        // The predicate's sub-field is $.a.b, shredded two levels down; one row holds a.b as a double equal to 3.
        VariantMetadata nestedMeta = Variants.metadata("a", "b", "name", "pad");
        nested = createTable("nested");
        nested.newAppend().appendFile(write(nested, nestedMeta, nestedShredding(nestedMeta),
                id -> nestedRow(nestedMeta, id == MISTYPED_ID ? Variants.of(3.0d) : Variants.of(id / PER_BUCKET), id,
                        random)))
                .commit();

        // The sorted file again, rewritten without field ids: positional fallback ids may name another column.
        withoutIds = createTable("noids");
        withoutIds.newAppend().appendFile(withoutFieldIds(withoutIds, sorted)).commit();

        // bucket is a double; one row group also holds a NaN, which the engine orders above every number.
        doubles = createTable("doubles");
        VariantMetadata doubleMeta = Variants.metadata("bucket", "name", "pad");
        doubles.newAppend().appendFile(write(doubles, doubleMeta, shreddedAs(doubleMeta, Variants.of(0.0d)),
                id -> row(doubleMeta, Variants.of(id == NAN_ID ? Double.NaN : (double) (id / PER_BUCKET)), id,
                        random)))
                .commit();

        withDeletes = createTable("deletes");
        DataFile data = write(withDeletes, meta, shreddedAs(meta, true),
                id -> row(meta, Variants.of(id / PER_BUCKET), id, random));
        withDeletes.newAppend().appendFile(data).commit();
        RowDelta delta = withDeletes.newRowDelta();
        OutputFileFactory files = OutputFileFactory.builderFor(withDeletes, 1, 1).format(FileFormat.PUFFIN).build();
        BaseDVFileWriter dvWriter = new BaseDVFileWriter(files, path -> null);
        try (dvWriter) {
            for (long pos : DELETED_POSITIONS) {
                dvWriter.delete(data.location(), pos, withDeletes.spec(), null);
            }
        }
        for (DeleteFile dv : dvWriter.result().deleteFiles()) {
            delta.addDeletes(dv);
        }
        delta.commit();
    }

    @AfterClass
    public static void cleanup() throws IOException {
        for (File dir : TEMP_DIRS) {
            try (var paths = Files.walk(dir.toPath())) {
                paths.sorted(Comparator.reverseOrder()).map(java.nio.file.Path::toFile).forEach(File::delete);
            }
        }
    }

    // ---- tests ----

    @Test
    public void withoutAVariantPredicateEveryRowGroupIsRead() throws Exception {
        Assert.assertEquals(ROWS, read(sorted, null).size());
    }

    @Test
    public void equalityOnAnIntSkipsRowGroups() throws Exception {
        Set<Integer> ids = read(sorted, Expressions.equal(Expressions.extract(V, "$.bucket", "int"), 3));
        assertContainsBucket(ids, 3);
        assertSkipped(ids);
    }

    @Test
    public void equalityOnALongLiteralSkipsRowGroups() throws Exception {
        Set<Integer> ids = read(sorted, Expressions.equal(Expressions.extract(V, "$.bucket", "long"), 3L));
        assertContainsBucket(ids, 3);
        assertSkipped(ids);
    }

    /** The shape the optimizer turns {@code LIKE 'kd%'} into. */
    @Test
    public void stringPrefixRangeSkipsRowGroups() throws Exception {
        Expression like =
                Expressions.and(Expressions.greaterThanOrEqual(Expressions.extract(V, "$.name", "string"), "kd"),
                        Expressions.lessThan(Expressions.extract(V, "$.name", "string"), "ke"));
        Set<Integer> ids = read(sorted, like);
        assertContainsBucket(ids, 3);
        assertSkipped(ids);
    }

    @Test
    public void eitherSideOfAnOrIsKept() throws Exception {
        Expression either = Expressions.or(Expressions.equal(Expressions.extract(V, "$.bucket", "int"), 3),
                Expressions.equal(Expressions.extract(V, "$.bucket", "int"), 17));
        Set<Integer> ids = read(sorted, either);
        assertContainsBucket(ids, 3);
        assertContainsBucket(ids, 17);
        assertSkipped(ids);
    }

    @Test
    public void aLiteralInsideARowGroupKeepsThatRowGroup() throws Exception {
        // Each literal splits a row group: the group's minimum decides "<", its maximum decides ">", so a bound read
        // from the wrong end of the statistics loses the rows on the near side of the literal.
        for (int literal : new int[] { 5_003, 10_007, 15_011 }) {
            Set<Integer> below = read(rising, Expressions.lessThan(Expressions.extract(V, "$.bucket", "int"), literal));
            for (int id = 0; id < literal; id++) {
                Assert.assertTrue("row " + id + " < " + literal + " was lost", below.contains(id));
            }
            Assert.assertTrue("row groups above " + literal + " should be skipped", below.size() < ROWS - 2_000);
            Set<Integer> above =
                    read(rising, Expressions.greaterThan(Expressions.extract(V, "$.bucket", "int"), literal));
            for (int id = literal + 1; id < ROWS; id++) {
                Assert.assertTrue("row " + id + " > " + literal + " was lost", above.contains(id));
            }
            Assert.assertTrue("row groups below " + literal + " should be skipped", above.size() < ROWS - 2_000);
        }
    }

    @Test
    public void aLiteralOutsideEveryRangeSkipsEverything() throws Exception {
        Assert.assertTrue(
                read(sorted, Expressions.greaterThan(Expressions.extract(V, "$.bucket", "int"), 1_000)).isEmpty());
    }

    @Test
    public void aLiteralOfAnotherKindSkipsNothing() throws Exception {
        Assert.assertEquals(ROWS,
                read(sorted, Expressions.equal(Expressions.extract(V, "$.bucket", "string"), "3")).size());
    }

    @Test
    public void notIsNotModelledAndSkipsNothing() throws Exception {
        Assert.assertEquals(ROWS,
                read(sorted, Expressions.not(Expressions.equal(Expressions.extract(V, "$.bucket", "int"), 3))).size());
    }

    @Test
    public void aSubFieldNotInTheFileSkipsNothing() throws Exception {
        Assert.assertEquals(ROWS,
                read(sorted, Expressions.equal(Expressions.extract(V, "$.missing", "int"), 3)).size());
    }

    /**
     * A value of another type sits in the sub-field's {@code value} column, out of sight of the {@code typed_value}
     * statistics. Its row group must be read, or the row (3.0 = 3 to the engine) is lost.
     */
    @Test
    public void aRowGroupWithAMistypedValueIsKept() throws Exception {
        Set<Integer> ids = read(mistyped, Expressions.equal(Expressions.extract(V, "$.bucket", "int"), 3));
        Assert.assertTrue("the mistyped row's row group must be read", ids.contains(MISTYPED_ID));
        assertContainsBucket(ids, 3);
        Assert.assertFalse("a row group without a mistyped value is still skipped", ids.contains(ABSENT_ID));
        assertSkipped(ids);
    }

    @Test
    public void aSubFieldInTheResidualValueSkipsNothing() throws Exception {
        Assert.assertEquals(ROWS,
                read(bucketInResidual, Expressions.equal(Expressions.extract(V, "$.bucket", "int"), 3)).size());
    }

    /**
     * A VARIANT null is stored in the sub-field's {@code value} column, out of sight of the {@code typed_value}
     * statistics, so its row group is kept like one with a mistyped value.
     */
    @Test
    public void aRowGroupWithAVariantNullIsKept() throws Exception {
        Set<Integer> ids = read(variantNull, Expressions.equal(Expressions.extract(V, "$.bucket", "int"), 3));
        Assert.assertTrue("the VARIANT null's row group must be read", ids.contains(NULL_ID));
        assertContainsBucket(ids, 3);
        assertSkipped(ids);
    }

    /** A sub-field two objects down is bounded by its own columns, and a mistyped value there is not lost. */
    @Test
    public void aNestedPathSkipsRowGroupsAndKeepsAMistypedValue() throws Exception {
        VariantProjectionPlan plan = plan(List.of(List.of(V, "a", "b"), List.of(V, "name"), List.of("id")));
        Set<Integer> ids = read(nested, Expressions.equal(Expressions.extract(V, "$.a.b", "int"), 3), plan);
        assertContainsBucket(ids, 3);
        Assert.assertTrue("the mistyped a.b row's row group must be read", ids.contains(MISTYPED_ID));
        assertSkipped(ids);
        // Above every typed value, only the row group holding the mistyped value is still read.
        Set<Integer> above = read(nested, Expressions.greaterThan(Expressions.extract(V, "$.a.b", "int"), 1_000), plan);
        Assert.assertTrue("the mistyped a.b row's row group must be read", above.contains(MISTYPED_ID));
        Assert.assertFalse("a row group of typed values only is skipped", above.contains(3 * PER_BUCKET));
        assertSkipped(above);
    }

    /**
     * Without field ids the reader falls back to positional ids, which need not be the table's, so a sub-field could
     * be bounded by another column's statistics. Such a file skips no row group and loses no row.
     */
    @Test
    public void aFileWithoutFieldIdsSkipsNothing() throws Exception {
        Set<Integer> ids = read(withoutIds, Expressions.equal(Expressions.extract(V, "$.bucket", "int"), 3));
        Assert.assertEquals(ROWS, ids.size());
    }

    /**
     * A double sub-field still skips on equality, and a row group holding a NaN is kept for "greater than" whatever
     * its upper bound says: the engine orders NaN above every number.
     */
    @Test
    public void aDoubleSubFieldWithANaN() throws Exception {
        Set<Integer> equal = read(doubles, Expressions.equal(Expressions.extract(V, "$.bucket", "double"), 3.0d));
        assertContainsBucket(equal, 3);
        assertSkipped(equal);
        Set<Integer> above =
                read(doubles, Expressions.greaterThan(Expressions.extract(V, "$.bucket", "double"), 100.0d));
        Assert.assertTrue("the NaN row's row group must be read", above.contains(NAN_ID));
        Set<Integer> below = read(doubles, Expressions.lessThan(Expressions.extract(V, "$.bucket", "double"), 1.0d));
        assertContainsBucket(below, 0);
        assertSkipped(below);
    }

    /** Skipped row groups and deletion-vector positions must line up: positions are file-absolute. */
    @Test
    public void deletesStillApplyWhenRowGroupsAreSkipped() throws Exception {
        Set<Integer> ids = read(withDeletes, Expressions.equal(Expressions.extract(V, "$.bucket", "int"), 3));
        for (int id = 3 * PER_BUCKET; id < 4 * PER_BUCKET; id++) {
            boolean deleted = id == 3_000 || id == 3_001 || id == 3_999;
            Assert.assertEquals("row " + id, !deleted, ids.contains(id));
        }
        assertSkipped(ids);
    }

    /** The factory ships the predicate and the temporal options to the readers by Java serialization. */
    @Test
    public void thePredicateAndOptionsSurviveSerialization() throws Exception {
        Expression expression =
                Expressions.and(Expressions.greaterThanOrEqual(Expressions.extract(V, "$.name", "string"), "kd"),
                        Expressions.equal(Expressions.extract(V, "$.bucket", "int"), 3));
        TemporalReadOptions options = new TemporalReadOptions(true, false, false, false, ZoneId.of("Asia/Riyadh"));
        Expression expressionCopy = roundTrip(expression);
        Assert.assertEquals(options, roundTrip(options));
        Assert.assertEquals(expression.toString(), expressionCopy.toString());
        assertContainsBucket(read(sorted, expressionCopy), 3);
    }

    // ---- fixture ----

    private static Set<Integer> read(Table table, Expression variantPredicate) throws Exception {
        return read(table, variantPredicate, plan());
    }

    private static Set<Integer> read(Table table, Expression variantPredicate, VariantProjectionPlan plan)
            throws Exception {
        List<FileScanTask> tasks = new ArrayList<>();
        try (CloseableIterable<FileScanTask> planned = table.newScan().planFiles()) {
            planned.forEach(tasks::add);
        }
        Assert.assertEquals(1, tasks.size());
        FileScanTask task = tasks.get(0);
        InputFile input = table.io().newInputFile(task.file().location());
        VariantBoundsEvaluator evaluator =
                variantPredicate == null ? null : new VariantBoundsEvaluator(table.schema(), variantPredicate, null);
        CloseableIterable<Record> rows = IcebergFileRecordReader.openPrunedReadIfEligible(table.io(), input, task,
                table.schema(), table.schema(), plan, true, null, evaluator);
        Assert.assertNotNull("the fixture must take the pruned read", rows);
        Set<Integer> ids = new TreeSet<>();
        try (rows) {
            for (Record row : rows) {
                Assert.assertTrue("duplicate row", ids.add((Integer) row.getField("id")));
            }
        }
        return ids;
    }

    private static void assertContainsBucket(Set<Integer> ids, int bucket) {
        for (int id = bucket * PER_BUCKET; id < (bucket + 1) * PER_BUCKET; id++) {
            Assert.assertTrue("row " + id + " of bucket " + bucket + " was lost", ids.contains(id));
        }
    }

    private static void assertSkipped(Set<Integer> ids) {
        Assert.assertTrue("most row groups should be skipped, read " + ids.size() + " of " + ROWS,
                ids.size() < ROWS / 4);
    }

    /** Requests {@code v.bucket}, {@code v.name} and {@code id}, so {@code pad} is pruned and the pruned read runs. */
    private static VariantProjectionPlan plan() throws Exception {
        return plan(List.of(List.of(V, "bucket"), List.of(V, "name"), List.of("id")));
    }

    private static VariantProjectionPlan plan(List<List<String>> paths) throws Exception {
        ARecordType projected = ProjectionFiltrationTypeUtil.getRecordType(paths);
        VariantProjectionPlan plan = VariantProjectionPlan.from(schema(), projected, true);
        Assert.assertFalse(plan.isEmpty());
        return plan;
    }

    private static Variant row(VariantMetadata meta, VariantValue bucket, int id, Random random) {
        ShreddedObject obj = Variants.object(meta);
        if (bucket != null) {
            obj.put("bucket", bucket);
        }
        obj.put("name", Variants.of(name(id)));
        obj.put("pad", Variants.of(IcebergScanTaskSplittingTest.randomPayload(random, 40)));
        return Variant.of(meta, obj);
    }

    private static Variant nestedRow(VariantMetadata meta, VariantValue b, int id, Random random) {
        ShreddedObject a = Variants.object(meta);
        a.put("b", b);
        ShreddedObject obj = Variants.object(meta);
        obj.put("a", a);
        obj.put("name", Variants.of(name(id)));
        obj.put("pad", Variants.of(IcebergScanTaskSplittingTest.randomPayload(random, 40)));
        return Variant.of(meta, obj);
    }

    /** The shredded layout of a representative row: every field typed, or {@code bucket} left in the residual. */
    private static org.apache.parquet.schema.Type shreddedAs(VariantMetadata meta, boolean shredBucket)
            throws Exception {
        return shreddedAs(meta, shredBucket ? Variants.of(0) : null);
    }

    /** The shredded layout of a row whose bucket is {@code bucketSample}, or left in the residual when it is null. */
    private static org.apache.parquet.schema.Type shreddedAs(VariantMetadata meta, VariantValue bucketSample)
            throws Exception {
        ShreddedObject sample = Variants.object(meta);
        if (bucketSample != null) {
            sample.put("bucket", bucketSample);
        }
        sample.put("name", Variants.of("sample"));
        sample.put("pad", Variants.of("sample"));
        return toParquetSchema(sample);
    }

    /** {@code a} shredded as an object whose {@code b} is an int. */
    private static org.apache.parquet.schema.Type nestedShredding(VariantMetadata meta) throws Exception {
        ShreddedObject a = Variants.object(meta);
        a.put("b", Variants.of(0));
        ShreddedObject sample = Variants.object(meta);
        sample.put("a", a);
        sample.put("name", Variants.of("sample"));
        sample.put("pad", Variants.of("sample"));
        return toParquetSchema(sample);
    }

    private static org.apache.parquet.schema.Type toParquetSchema(ShreddedObject sample) throws Exception {
        java.lang.reflect.Method toParquetSchema = Class.forName("org.apache.iceberg.parquet.ParquetVariantUtil")
                .getDeclaredMethod("toParquetSchema", VariantValue.class);
        toParquetSchema.setAccessible(true);
        return (org.apache.parquet.schema.Type) toParquetSchema.invoke(null, (VariantObject) sample);
    }

    private static DataFile write(Table table, VariantMetadata meta, org.apache.parquet.schema.Type typed,
            IntFunction<Variant> rows) throws IOException {
        String path = table.location() + "/data/" + System.nanoTime() + ".parquet";
        OutputFile out = table.io().newOutputFile(path);
        GenericRecord template = GenericRecord.create(table.schema());
        try (FileAppender<Record> writer = Parquet.write(out).schema(table.schema())
                .set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, Integer.toString(ROW_GROUP_BYTES))
                .createWriterFunc(GenericParquetWriter::create).variantShreddingFunc((fid, n) -> typed).build()) {
            for (int id = 0; id < ROWS; id++) {
                Record row = template.copy();
                row.setField("id", id);
                row.setField(V, rows.apply(id));
                writer.add(row);
            }
            writer.close();
            Assert.assertTrue("the file must hold many row groups", writer.splitOffsets().size() > 8);
            return DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                    .withFileSizeInBytes(out.toInputFile().getLength()).withRecordCount(ROWS)
                    .withMetrics(writer.metrics()).withSplitOffsets(writer.splitOffsets()).build();
        }
    }

    /**
     * Copies the only data file of {@code source} into {@code target} with every field id removed from its schema, as a
     * writer that does not know Iceberg would leave it. Row groups and their statistics are written anew.
     */
    private static DataFile withoutFieldIds(Table target, Table source) throws IOException {
        String from;
        try (CloseableIterable<FileScanTask> planned = source.newScan().planFiles()) {
            from = planned.iterator().next().file().location();
        }
        String to = target.location() + "/data/" + System.nanoTime() + ".parquet";
        org.apache.hadoop.conf.Configuration conf = new org.apache.hadoop.conf.Configuration();
        MessageType withIds;
        try (org.apache.parquet.hadoop.ParquetFileReader footer = org.apache.parquet.hadoop.ParquetFileReader
                .open(HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(from), conf))) {
            withIds = footer.getFileMetaData().getSchema();
        }
        MessageType noIds = new MessageType(withIds.getName(), stripIds(withIds).getFields());
        Assert.assertNotEquals(withIds, noIds);
        int rowGroups;
        try (ParquetReader<Group> in = ParquetReader
                .builder(new GroupReadSupport(), new org.apache.hadoop.fs.Path(from)).withConf(conf).build();
                ParquetWriter<Group> out = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(to))
                        .withConf(conf).withType(noIds).withRowGroupSize(ROW_GROUP_BYTES).build()) {
            for (Group row = in.read(); row != null; row = in.read()) {
                out.write(row);
            }
        }
        try (org.apache.parquet.hadoop.ParquetFileReader written = org.apache.parquet.hadoop.ParquetFileReader
                .open(HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(to), conf))) {
            Assert.assertFalse(
                    org.apache.iceberg.parquet.ParquetSchemaUtil.hasIds(written.getFileMetaData().getSchema()));
            rowGroups = written.getRowGroups().size();
        }
        Assert.assertTrue("the file must hold many row groups", rowGroups > 8);
        return DataFiles.builder(target.spec()).withPath(to).withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(new File(to).length()).withRecordCount(ROWS).build();
    }

    private static GroupType stripIds(GroupType group) {
        List<org.apache.parquet.schema.Type> fields = new ArrayList<>();
        for (org.apache.parquet.schema.Type field : group.getFields()) {
            if (field.isPrimitive()) {
                org.apache.parquet.schema.PrimitiveType primitive = field.asPrimitiveType();
                org.apache.parquet.schema.Types.PrimitiveBuilder<org.apache.parquet.schema.PrimitiveType> builder =
                        org.apache.parquet.schema.Types.primitive(primitive.getPrimitiveTypeName(),
                                primitive.getRepetition());
                if (primitive
                        .getPrimitiveTypeName() == org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY) {
                    builder = builder.length(primitive.getTypeLength());
                }
                fields.add(builder.as(primitive.getLogicalTypeAnnotation()).named(primitive.getName()));
            } else {
                fields.add(stripIds(field.asGroupType()));
            }
        }
        return org.apache.parquet.schema.Types.buildGroup(group.getRepetition()).as(group.getLogicalTypeAnnotation())
                .addFields(fields.toArray(new org.apache.parquet.schema.Type[0])).named(group.getName());
    }

    private static Table createTable(String name) throws IOException {
        File dir = Files.createTempDirectory("rowgroup-" + name).toFile();
        TEMP_DIRS.add(dir);
        Map<String, String> props = new HashMap<>();
        props.put(TableProperties.FORMAT_VERSION, "3");
        return new HadoopTables(new org.apache.hadoop.conf.Configuration()).create(schema(),
                PartitionSpec.unpartitioned(), props, new File(dir, "tbl").getAbsolutePath());
    }

    @SuppressWarnings("unchecked")
    private static <T> T roundTrip(T value) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(value);
        }
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return (T) in.readObject();
        }
    }
}
