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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.IntPredicate;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Equality deletes keyed on fields of structs the query does not read. Row {@code i} holds {@code i} in every column,
 * so each case names the rows its deletes remove by id.
 */
public class NestedDeleteKeysTest {

    private static final int ROWS = 100;
    private static final Types.IntegerType INT = Types.IntegerType.get();

    /** {@code s.id} has the name of the top-level column; {@code r.k} and its struct are required. */
    private static final Schema COLUMNS =
            new Schema(Types.NestedField.optional(1, "id", INT), Types.NestedField.optional(2, "top", INT),
                    Types.NestedField.optional(3, "s", Types.StructType.of(Types.NestedField.optional(6, "k", INT),
                            Types.NestedField.optional(7, "other", INT), Types.NestedField.optional(8, "id", INT),
                            Types.NestedField.optional(9, "in",
                                    Types.StructType.of(Types.NestedField.optional(12, "k", INT),
                                            Types.NestedField.optional(13, "other", INT))))),
                    Types.NestedField.required(4, "r",
                            Types.StructType.of(Types.NestedField.required(10, "k", INT),
                                    Types.NestedField.optional(11, "other", INT))),
                    Types.NestedField.optional(5, "last", INT));

    // Iceberg's in-memory files outlive the catalog, so names are never reused
    private static int files;

    private InMemoryCatalog catalog;
    private Table table;
    private Schema schema;

    @Before
    public void createTable() throws Exception {
        catalog = new InMemoryCatalog();
        catalog.initialize("nested-delete-keys", Map.of());
        catalog.createNamespace(Namespace.of("ns"));
        table = catalog.createTable(TableIdentifier.of("ns", "t"), COLUMNS);
        schema = table.schema();
        append(0);
    }

    @After
    public void closeCatalog() throws Exception {
        catalog.close();
    }

    @Test
    public void optionalKey() throws Exception {
        delete(20, "s.k");
        assertKept(ROWS, id -> id >= 20);
    }

    @Test
    public void requiredKey() throws Exception {
        delete(20, "r.k");
        assertKept(ROWS, id -> id >= 20);
    }

    @Test
    public void keyNamedLikeATopLevelColumn() throws Exception {
        delete(20, "s.id");
        assertKept(ROWS, id -> id >= 20);
    }

    @Test
    public void keyTwoStructsDeep() throws Exception {
        delete(20, "s.in.k");
        assertKept(ROWS, id -> id >= 20);
    }

    @Test
    public void keyOfSeveralFields() throws Exception {
        delete(20, "top", "s.k", "s.in.k", "r.k");
        assertKept(ROWS, id -> id >= 20);
    }

    @Test
    public void deleteFilesWithDifferentKeys() throws Exception {
        delete(5, "top");
        delete(10, "s.k");
        delete(15, "s.in.k");
        delete(20, "r.k");
        assertKept(ROWS, id -> id >= 20);
    }

    @Test
    public void dataNewerThanTheDeletesIsKept() throws Exception {
        delete(20, "s.k");
        append(ROWS);
        assertKept(2 * ROWS, id -> id >= 20);
    }

    /** The variant-pruned read applies its deletes through a filter of its own. */
    @Test
    public void theVariantPrunedReadsDeleteFilter() throws Exception {
        delete(20, "s.k");
        FileScanTask task = tasks().get(0);
        PositionlessGenericDeleteFilter filter =
                new PositionlessGenericDeleteFilter(table.io(), task, schema, schema.select("id"));
        Predicate<Record> keep = filter.eqDeletedRowFilter();
        Schema required = filter.requiredSchema();
        List<Integer> kept = new ArrayList<>();
        try (CloseableIterable<Record> rows = Parquet.read(inputFile(task)).project(required)
                .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(required, fileSchema)).build()) {
            for (Record row : rows) {
                if (keep.test(row)) {
                    kept.add((Integer) row.getField("id"));
                }
            }
        }
        Assert.assertEquals(ids(ROWS, id -> id >= 20), kept);
    }

    @Test
    public void onlyTheMissingKeyIsAdded() throws Exception {
        delete(20, "s.k");
        FileScanTask task = tasks().get(0);
        Schema added = NestedDeleteKeys.addMissing(task, schema, schema.select("id", "last"));
        Assert.assertEquals("after the columns the query reads", List.of("id", "last", "s"),
                added.columns().stream().map(Types.NestedField::name).collect(Collectors.toList()));
        Assert.assertEquals("without the rest of the struct", schema.select("s.k").asStruct().fields(),
                added.select("s").asStruct().fields());

        Schema readsTheKey = schema.select("id", "s");
        Assert.assertSame(readsTheKey, NestedDeleteKeys.addMissing(task, schema, readsTheKey));
    }

    @Test
    public void aTopLevelKeyIsLeftToIceberg() throws Exception {
        delete(20, "top");
        Schema requested = schema.select("id");
        Assert.assertSame(requested, NestedDeleteKeys.addMissing(tasks().get(0), schema, requested));
    }

    /** Scans read whole top-level columns; if one ever read part of a struct, it must not lose every row silently. */
    @Test
    public void aStructReadWithoutItsKeyIsRejected() throws Exception {
        delete(20, "s.k");
        FileScanTask task = tasks().get(0);
        Assert.assertThrows(IllegalStateException.class,
                () -> NestedDeleteKeys.addMissing(task, schema, schema.select("id", "s.other")));
    }

    /** When this fails, Iceberg reads nested keys correctly and {@link NestedDeleteKeys} can go. */
    @Test
    public void icebergsOwnReaderStillDeletesEveryRow() throws Exception {
        delete(20, "s.k");
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table).select("id").build()) {
            Assert.assertFalse(rows.iterator().hasNext());
        }
    }

    /** Reads without any key column, without any column, and whole, with and without the delete cache. */
    private void assertKept(int rowCount, IntPredicate kept) throws Exception {
        List<Integer> expected = ids(rowCount, kept);
        for (IcebergDeleteCache cache : Arrays.asList(null, new IcebergDeleteCache())) {
            Assert.assertEquals(expected, readIds(cache, schema.select("id")));
            Assert.assertEquals(expected, readIds(cache, schema));
            Assert.assertEquals("COUNT(*)", expected.size(), read(cache, schema.select(List.of())).size());
        }
    }

    private static List<Integer> ids(int rowCount, IntPredicate kept) {
        return IntStream.range(0, rowCount).filter(kept).boxed().collect(Collectors.toList());
    }

    private List<Integer> readIds(IcebergDeleteCache cache, Schema projected) throws Exception {
        return read(cache, projected).stream().map(row -> (Integer) row.getField("id")).sorted()
                .collect(Collectors.toList());
    }

    private List<Record> read(IcebergDeleteCache cache, Schema projected) throws Exception {
        List<Record> read = new ArrayList<>();
        for (FileScanTask task : tasks()) {
            try (CloseableIterable<Record> rows = IcebergFileRecordReader.openStandardRead(table.io(), inputFile(task),
                    task, schema, projected, cache)) {
                rows.forEach(row -> read.add(row.copy()));
            }
        }
        return read;
    }

    private List<FileScanTask> tasks() throws Exception {
        List<FileScanTask> tasks = new ArrayList<>();
        try (CloseableIterable<FileScanTask> planned = table.newScan().planFiles()) {
            planned.forEach(tasks::add);
        }
        return tasks;
    }

    private InputFile inputFile(FileScanTask task) {
        return table.io().newInputFile(task.file().location(), task.file().fileSizeInBytes());
    }

    private void append(int firstId) throws Exception {
        OutputFile file = newFile();
        FileAppender<Record> appender =
                Parquet.write(file).schema(schema).createWriterFunc(GenericParquetWriter::create).build();
        try (FileAppender<Record> writer = appender) {
            for (int id = firstId; id < firstId + ROWS; id++) {
                writer.add(row(schema.asStruct(), id));
            }
        }
        table.newAppend().appendFile(DataFiles.builder(PartitionSpec.unpartitioned()).withInputFile(file.toInputFile())
                .withMetrics(appender.metrics()).withFormat(FileFormat.PARQUET).build()).commit();
    }

    /** Deletes the rows below {@code count} by the values of {@code key}. */
    private void delete(int count, String... key) throws Exception {
        Schema deleteSchema = schema.select(key);
        EqualityDeleteWriter<Record> writer =
                Parquet.writeDeletes(newFile()).forTable(table).rowSchema(deleteSchema)
                        .createWriterFunc(GenericParquetWriter::create).equalityFieldIds(Arrays.stream(key)
                                .map(name -> schema.findField(name).fieldId()).collect(Collectors.toList()))
                        .overwrite().buildEqualityWriter();
        try (EqualityDeleteWriter<Record> open = writer) {
            for (int id = 0; id < count; id++) {
                open.write(row(deleteSchema.asStruct(), id));
            }
        }
        table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
    }

    private OutputFile newFile() {
        return table.io().newOutputFile(table.location() + "/file-" + files++ + ".parquet");
    }

    private static Record row(Types.StructType type, int id) {
        GenericRecord row = GenericRecord.create(type);
        for (Types.NestedField field : type.fields()) {
            row.setField(field.name(), field.type().isStructType() ? row(field.type().asStructType(), id) : id);
        }
        return row;
    }
}
