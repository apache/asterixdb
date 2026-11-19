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

import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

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
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Heap held by the equality delete sets of readers reading, at the same time, data files that one delete file applies
 * to, as the partitions of a node do. The delete file's rows are shared through the scan's delete cache, but each
 * reader keeps a set of its own built from them, so without sharing the set the heap grows with the number of readers.
 */
public class IcebergEqualityDeleteSetHeapTest {

    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "payload", Types.LongType.get()));
    private static final int DATA_FILES = 8;
    private static final int ROWS_PER_FILE = 1_000;
    // large enough that one reader's set dwarfs the noise of a heap reading, small enough for the test heap
    private static final int DELETE_KEYS = 400_000;

    private static File warehouse;
    private static List<FileScanTask> tasks;
    private static FileIO io;

    @BeforeClass
    public static void createTable() throws Exception {
        warehouse = Files.createTempDirectory("iceberg-eq-delete-heap").toFile();
        HadoopTables tables = new HadoopTables(new org.apache.hadoop.conf.Configuration());
        Table table = tables.create(SCHEMA, PartitionSpec.unpartitioned(), Map.of(TableProperties.FORMAT_VERSION, "2"),
                warehouse.toString());
        for (int f = 0; f < DATA_FILES; f++) {
            table.newAppend().appendFile(writeDataFile(f)).commit();
        }
        table.newRowDelta().addDeletes(writeEqualityDelete(table)).commit();
        tasks = new ArrayList<>();
        try (CloseableIterable<FileScanTask> planned = table.newScan().planFiles()) {
            planned.forEach(tasks::add);
        }
        Assert.assertEquals(DATA_FILES, tasks.size());
        for (FileScanTask task : tasks) {
            Assert.assertEquals("the equality delete must apply to every data file", 1, task.deletes().size());
        }
        io = table.io();
    }

    @AfterClass
    public static void deleteWarehouse() throws Exception {
        org.apache.commons.io.FileUtils.deleteDirectory(warehouse);
    }

    /**
     * Eight readers holding their data files open must not hold much more than one reader does: the delete file is
     * one, and so should its set be.
     */
    @Test
    public void heapHeldForEqualityDeletesDoesNotGrowWithReaders() throws Exception {
        IcebergDeleteCache oneCache = new IcebergDeleteCache();
        long one = retainedWhileOpen(1, oneCache);
        long eight = retainedWhileOpen(DATA_FILES, new IcebergDeleteCache());
        long oneUncached = retainedWhileOpen(1, null);
        long eightUncached = retainedWhileOpen(DATA_FILES, null);
        System.out.printf(
                "equality delete heap, %d keys: cache 1 reader %d MB, %d readers %d MB;"
                        + " no cache 1 reader %d MB, %d readers %d MB; cache charged %d bytes%n",
                DELETE_KEYS, mb(one), DATA_FILES, mb(eight), mb(oneUncached), DATA_FILES, mb(eightUncached),
                oneCache.cachedSize());
        Assert.assertTrue("one reader must hold a measurable set", one > 4L * 1024 * 1024);
        Assert.assertTrue("8 readers held " + mb(eight) + " MB against " + mb(one) + " MB for one reader",
                eight < 2 * one);
    }

    /** Opens {@code readers} data files at once, reads one row of each, and measures the heap they hold meanwhile. */
    private static long retainedWhileOpen(int readers, IcebergDeleteCache cache) throws Exception {
        long before = usedAfterGc();
        List<CloseableIterable<Record>> open = new ArrayList<>();
        try {
            for (int r = 0; r < readers; r++) {
                FileScanTask task = tasks.get(r);
                InputFile inFile = io.newInputFile(task.file().location(), task.file().fileSizeInBytes());
                CloseableIterable<Record> rows =
                        IcebergFileRecordReader.openStandardRead(io, inFile, task, SCHEMA, SCHEMA, cache);
                open.add(rows);
                Iterator<Record> it = rows.iterator();
                Assert.assertTrue(it.hasNext());
                it.next();
            }
            return usedAfterGc() - before;
        } finally {
            for (CloseableIterable<Record> rows : open) {
                rows.close();
            }
            // keeps the cache, and with it the shared rows, reachable until the reading above is taken
            Assert.assertTrue(cache == null || cache.size() >= 0);
        }
    }

    private static long usedAfterGc() throws InterruptedException {
        MemoryMXBean memory = ManagementFactory.getMemoryMXBean();
        long used = Long.MAX_VALUE;
        for (int i = 0; i < 5; i++) {
            System.gc();
            Thread.sleep(50);
            used = Math.min(used, memory.getHeapMemoryUsage().getUsed());
        }
        return used;
    }

    private static long mb(long bytes) {
        return bytes / (1024 * 1024);
    }

    private static DataFile writeDataFile(int fileIndex) throws Exception {
        File file = new File(warehouse, "data/part-" + fileIndex + ".parquet");
        Assert.assertTrue(file.getParentFile().mkdirs() || file.getParentFile().exists());
        FileAppender<Record> appender = Parquet.write(org.apache.iceberg.Files.localOutput(file)).schema(SCHEMA)
                .createWriterFunc(GenericParquetWriter::create).build();
        GenericRecord template = GenericRecord.create(SCHEMA);
        try (FileAppender<Record> writer = appender) {
            for (int i = 0; i < ROWS_PER_FILE; i++) {
                Record record = template.copy();
                // ids spread over twice the delete keys, so each file's id range overlaps the delete file's and the
                // planner keeps the delete for it, while the upper half of the rows survives
                record.setField("id", (long) i * (2L * DELETE_KEYS / ROWS_PER_FILE) + fileIndex);
                record.setField("payload", (long) i);
                writer.add(record);
            }
        }
        return DataFiles.builder(PartitionSpec.unpartitioned()).withInputFile(org.apache.iceberg.Files.localInput(file))
                .withMetrics(appender.metrics()).withFormat(FileFormat.PARQUET).build();
    }

    private static DeleteFile writeEqualityDelete(Table table) throws Exception {
        Schema deleteSchema = SCHEMA.select("id");
        File file = new File(warehouse, "data/eq-delete.parquet");
        EqualityDeleteWriter<Record> writer = Parquet.writeDeletes(org.apache.iceberg.Files.localOutput(file))
                .forTable(table).rowSchema(deleteSchema).createWriterFunc(GenericParquetWriter::create)
                .equalityFieldIds(Collections.singletonList(SCHEMA.findField("id").fieldId())).overwrite()
                .buildEqualityWriter();
        GenericRecord template = GenericRecord.create(deleteSchema);
        try (EqualityDeleteWriter<Record> open = writer) {
            for (long key = 0; key < DELETE_KEYS; key++) {
                Record row = template.copy();
                row.setField("id", key);
                open.write(row);
            }
        }
        return writer.toDeleteFile();
    }
}
