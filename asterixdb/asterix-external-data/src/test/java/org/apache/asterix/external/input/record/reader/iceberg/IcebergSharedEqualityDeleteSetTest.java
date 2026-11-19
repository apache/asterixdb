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
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongPredicate;
import java.util.function.Predicate;

import org.apache.iceberg.AppendFiles;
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
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Large equality delete files are built into one set per node and shared by the readers of the data files they apply
 * to, rather than merged into a set of each reader's own. These tests pin down that a set is built once however many
 * readers use it, that it is held while in use whatever its size and dropped with its last reader, that
 * small files keep the merged set, that a failed build is never kept nor leaves a set held, and that every reader keeps
 * exactly the rows that are not deleted, alone and concurrently.
 */
public class IcebergSharedEqualityDeleteSetTest {

    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "grp", Types.IntegerType.get()));
    private static final int DATA_FILES = 8;
    private static final int ROWS_PER_FILE = 500;
    // keys of the large delete files: every tenth id, so they apply to every data file
    private static final int LARGE_KEYS = 400;

    private File warehouse;
    private Table table;
    private FailingFileIO io;

    @Before
    public void createWarehouse() throws Exception {
        warehouse = Files.createTempDirectory("iceberg-shared-eq-sets").toFile();
        HadoopTables tables = new HadoopTables(new org.apache.hadoop.conf.Configuration());
        table = tables.create(SCHEMA, PartitionSpec.unpartitioned(), Map.of(TableProperties.FORMAT_VERSION, "2"),
                warehouse.toString());
        io = new FailingFileIO(table.io());
    }

    @After
    public void deleteWarehouse() throws Exception {
        org.apache.commons.io.FileUtils.deleteDirectory(warehouse);
    }

    /** Readers of every data file a large delete applies to, all open at once, share one build of its set. */
    @Test
    public void readersOpenAtOnceShareOneBuild() throws Exception {
        List<FileScanTask> tasks = dataFilesWithOneLargeDelete();
        IcebergDeleteCache cache = sharingCache(1);
        List<CloseableIterable<Record>> open = openAll(tasks, cache);
        try {
            Assert.assertEquals("one set for all the readers", 1, cache.sharedSetBuilds());
            Assert.assertEquals(1, cache.sharedSets());
            Assert.assertEquals(liveIds(id -> id % 10 == 0), idsOf(open));
        } finally {
            closeAll(open);
        }
        Assert.assertEquals("dropped with its last reader", 0, cache.sharedSets());
        Assert.assertEquals("the rows the set is built from are cached once", 1, cache.size());
        Assert.assertTrue(cache.cachedSize() > 0);
        Assert.assertEquals(readAll(tasks, null), readAll(tasks, cache));
        Assert.assertEquals("one reader at a time: built again for each, from the cached rows", 1 + DATA_FILES,
                cache.sharedSetBuilds());
    }

    /** A set too large to keep is still shared while its readers use it, and dropped once the last is done. */
    @Test
    public void aSetOverTheBudgetIsSharedWhileInUseAndDroppedAfter() throws Exception {
        List<FileScanTask> tasks = dataFilesWithOneLargeDelete();
        IcebergDeleteCache cache = new IcebergDeleteCache(1, IcebergDeleteCache.MAX_TOTAL_SIZE, 1);
        List<CloseableIterable<Record>> open = openAll(tasks, cache);
        try {
            Assert.assertEquals("one set for all the readers", 1, cache.sharedSetBuilds());
            Assert.assertEquals(liveIds(id -> id % 10 == 0), idsOf(open));
        } finally {
            closeAll(open);
        }
        Assert.assertEquals("dropped with its last reader", 0, cache.sharedSets());
        Assert.assertEquals("never charged to the budget", 0, cache.cachedSize());
        Assert.assertEquals(readAll(tasks, null), readAll(tasks, cache));
        Assert.assertEquals("one reader at a time: built again for each", 1 + DATA_FILES, cache.sharedSetBuilds());
        Assert.assertEquals(0, cache.sharedSets());
    }

    /**
     * Below the threshold a file stays in Iceberg's merged set, so many small delete files still cost one lookup per
     * row; at the threshold it is shared. The two files differ by one row.
     */
    @Test
    public void onlyFilesAtTheThresholdAreShared() throws Exception {
        appendDataFiles();
        List<Long> large = new ArrayList<>();
        List<Long> small = new ArrayList<>();
        for (long k = 0; k < LARGE_KEYS; k++) {
            large.add(3 * k);
            if (k < LARGE_KEYS - 1) {
                small.add(3 * k + 1);
            }
        }
        table.newRowDelta().addDeletes(writeEqualityDelete("eq-large", "id", large))
                .addDeletes(writeEqualityDelete("eq-small", "id", small)).commit();
        List<FileScanTask> tasks = tasks();
        Set<Long> expected =
                liveIds(id -> id < 3L * LARGE_KEYS && (id % 3 == 0 || (id % 3 == 1 && id < 3L * (LARGE_KEYS - 1))));
        Assert.assertEquals(expected, readAll(tasks, null));

        IcebergDeleteCache atThreshold = sharingCache(LARGE_KEYS);
        Assert.assertEquals(expected, readAll(tasks, atThreshold));
        Assert.assertEquals("only the large file is shared, once per data file it applies to",
                withLarge(tasks, LARGE_KEYS), atThreshold.sharedSetBuilds());
        Assert.assertEquals("both files' rows are cached", 2, atThreshold.size());

        IcebergDeleteCache aboveBoth = sharingCache(LARGE_KEYS + 1);
        Assert.assertEquals(expected, readAll(tasks, aboveBoth));
        Assert.assertEquals("nothing is shared below the threshold", 0, aboveBoth.sharedSetBuilds());
        Assert.assertEquals(2, aboveBoth.size());
    }

    /**
     * Change data capture: every commit adds a data file and an equality delete of one row in each earlier file. Each
     * data file needs a different combination of delete files, and each delete file is built once across all of them.
     * A delete applies only to data written before it, so the key a commit deletes from its own file stays.
     */
    @Test
    public void cdcStaircase() throws Exception {
        int commits = 6;
        List<FileScanTask> tasks = cdcStaircase(commits);
        Set<Long> expected = cdcExpected(commits);
        Assert.assertEquals("Iceberg's own read must agree with the model", expected, readAll(tasks, null));
        IcebergDeleteCache cache = sharingCache(1);
        Assert.assertEquals(expected, readAll(tasks, cache));
        Assert.assertEquals("each delete file is built once", commits - 1, distinctDeletes(tasks));
        Assert.assertEquals("one set per large file, one merged set past the limit", staircaseBuilds(tasks),
                cache.sharedSetBuilds());
        Assert.assertEquals(0, cache.sharedSets());
    }

    /** Delete files keyed on different columns of one data file are shared each with its own key. */
    @Test
    public void deletesOnDifferentKeysInOneDataFile() throws Exception {
        appendDataFiles();
        List<Long> ids = new ArrayList<>();
        for (long k = 0; k < LARGE_KEYS; k++) {
            ids.add(10 * k);
        }
        table.newRowDelta().addDeletes(writeEqualityDelete("eq-id", "id", ids))
                .addDeletes(writeEqualityDelete("eq-grp", "grp", List.of(1, 4))).commit();
        List<FileScanTask> tasks = tasks();
        Set<Long> expected = liveIds(id -> id % 10 == 0 || grp(id) == 1 || grp(id) == 4);
        Assert.assertEquals(expected, readAll(tasks, null));
        IcebergDeleteCache cache = sharingCache(1);
        Assert.assertEquals(expected, readAll(tasks, cache));
        Assert.assertEquals("each key group shared on each data file", 2 * tasks.size(), cache.sharedSetBuilds());
    }

    /** A failed build is not kept and gives its budget back; the next reader builds it again. */
    @Test
    public void aFailedBuildIsDroppedAndRetried() throws Exception {
        List<FileScanTask> tasks = dataFilesWithOneLargeDelete();
        IcebergDeleteCache cache = sharingCache(1);
        io.failDeleteOpens(1);
        try {
            readAll(tasks, cache);
            Assert.fail("the failed build must surface");
        } catch (RuntimeException expected) {
            // the injected failure
        }
        Assert.assertEquals(0, cache.sharedSets());
        Assert.assertEquals(0, cache.cachedSize());
        Assert.assertEquals(readAll(tasks, null), readAll(tasks, cache));
        Assert.assertEquals("one failed build, then one per data file", 1 + DATA_FILES, cache.sharedSetBuilds());
    }

    /**
     * A reader whose second delete file fails has already taken the first one's set; it must give it back, or a set
     * too large to keep would stay held for the rest of the scan.
     */
    @Test
    public void aReaderFailingPartWayGivesBackTheSetsItTook() throws Exception {
        appendDataFiles();
        List<Long> ids = new ArrayList<>();
        for (long k = 0; k < LARGE_KEYS; k++) {
            ids.add(10 * k);
        }
        table.newRowDelta().addDeletes(writeEqualityDelete("eq-id", "id", ids))
                .addDeletes(writeEqualityDelete("eq-grp", "grp", List.of(1, 4))).commit();
        List<FileScanTask> tasks = tasks();
        IcebergDeleteCache cache = new IcebergDeleteCache(1, IcebergDeleteCache.MAX_TOTAL_SIZE, 1);
        io.failDeleteOpenNumber(2);
        FileScanTask task = tasks.get(0);
        try {
            openStandardRead(task, cache).close();
            Assert.fail("the failed build must surface");
        } catch (RuntimeException expected) {
            // the injected failure
        }
        Assert.assertEquals("the first set had been taken before the second failed", 2, cache.sharedSetBuilds());
        Assert.assertEquals("no set may stay held by the failed reader", 0, cache.sharedSets());
    }

    /**
     * Readers on a node read concurrently. Sixteen readers start together, each reads every data file of the
     * staircase, and every one must keep exactly the live rows; with a cache too small to keep any set they also
     * churn through taking and giving back, and none may stay held once all are done.
     */
    @Test
    public void concurrentReaders() throws Exception {
        int commits = 6;
        List<FileScanTask> tasks = cdcStaircase(commits);
        Set<Long> expected = cdcExpected(commits);
        int readers = 16;
        ExecutorService pool = Executors.newFixedThreadPool(readers);
        try {
            for (int round = 0; round < 20; round++) {
                boolean keep = round % 2 == 0;
                IcebergDeleteCache cache =
                        keep ? sharingCache(1) : new IcebergDeleteCache(1, IcebergDeleteCache.MAX_TOTAL_SIZE, 1);
                CountDownLatch start = new CountDownLatch(1);
                List<Future<Set<Long>>> results = new ArrayList<>();
                for (int r = 0; r < readers; r++) {
                    results.add(pool.submit(() -> {
                        start.await();
                        return readAll(tasks, cache);
                    }));
                }
                start.countDown();
                for (Future<Set<Long>> result : results) {
                    Assert.assertEquals("round " + round, expected, result.get());
                }
                Assert.assertEquals("round " + round + ": nothing left held", 0, cache.sharedSets());
            }
        } finally {
            pool.shutdownNow();
        }
    }

    /** Readers racing on a build that fails share its failure; none may return the rows it should have deleted. */
    @Test
    public void readersRacingOnAFailedBuildNeverReturnDeletedRows() throws Exception {
        List<FileScanTask> tasks = dataFilesWithOneLargeDelete();
        Set<Long> expected = readAll(tasks, null);
        IcebergDeleteCache cache = sharingCache(1);
        io.failDeleteOpens(1);
        int readers = 8;
        ExecutorService pool = Executors.newFixedThreadPool(readers);
        int failures = 0;
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Set<Long>>> results = new ArrayList<>();
            for (int r = 0; r < readers; r++) {
                results.add(pool.submit(() -> {
                    start.await();
                    return readAll(tasks, cache);
                }));
            }
            start.countDown();
            for (Future<Set<Long>> result : results) {
                try {
                    Assert.assertEquals(expected, result.get());
                } catch (ExecutionException e) {
                    failures++;
                }
            }
        } finally {
            pool.shutdownNow();
        }
        Assert.assertTrue("the injected failure must reach a reader", failures >= 1);
        Assert.assertEquals(expected, readAll(tasks, cache));
    }

    /**
     * A set the budget cannot keep is built again for each data file read after its last reader is done, and must be
     * built from the cached rows rather than read from storage each time, as the merged sets were before sharing.
     */
    @Test
    public void aSetNotKeptIsRebuiltFromCachedRowsNotStorage() throws Exception {
        List<FileScanTask> tasks = dataFilesWithOneLargeDelete();
        long charge = 8L * LARGE_KEYS;
        for (long total : new long[] { charge, charge + charge / 2 }) {
            IcebergDeleteCache cache = new IcebergDeleteCache(IcebergDeleteCache.MAX_ENTRY_SIZE, total, 1);
            int opensBefore = io.deleteOpens();
            Assert.assertEquals(liveIds(id -> id % 10 == 0), readAll(tasks, cache));
            Assert.assertEquals("budget " + total + ": the delete file is read once", 1,
                    io.deleteOpens() - opensBefore);
        }
    }

    /**
     * Each shared set costs a lookup per row, so more than a few large files on one data file share one set merged over
     * exactly those files; a few are shared one by one.
     */
    @Test
    public void manyLargeFilesOnOneDataFileShareOneMergedSet() throws Exception {
        appendDataFiles();
        int files = IcebergDeleteCache.MAX_SHARED_SETS_PER_GROUP + 2;
        RowDelta delta = table.newRowDelta();
        for (int j = 0; j < files; j++) {
            List<Long> keys = new ArrayList<>();
            for (long k = 0; k < 300; k++) {
                keys.add(13 * k + j);
            }
            delta.addDeletes(writeEqualityDelete("eq-mod-" + j, "id", keys));
        }
        delta.commit();
        List<FileScanTask> tasks = tasks();
        for (FileScanTask task : tasks) {
            Assert.assertEquals(files, task.deletes().size());
        }
        Set<Long> expected = liveIds(id -> id < 13L * 300 && id % 13 < files);
        Assert.assertEquals(expected, readAll(tasks, null));
        IcebergDeleteCache cache = sharingCache(1);
        List<CloseableIterable<Record>> open = openAll(tasks, cache);
        try {
            Assert.assertEquals("one merged set for all of them", 1, cache.sharedSetBuilds());
            Assert.assertEquals(1, cache.sharedSets());
            Assert.assertEquals(expected, idsOf(open));
        } finally {
            closeAll(open);
        }
        Assert.assertEquals(0, cache.sharedSets());
    }

    /**
     * Iceberg records its list of delete sets before loading them, so a filter asked again after a load failed part way
     * would return the partial list and keep deleted rows. It must fail again instead.
     */
    @Test
    public void aFilterAskedAgainAfterAFailedLoadFailsAgain() throws Exception {
        appendDataFiles();
        List<Long> ids = new ArrayList<>();
        for (long k = 0; k < LARGE_KEYS; k++) {
            ids.add(10 * k);
        }
        table.newRowDelta().addDeletes(writeEqualityDelete("eq-id", "id", ids))
                .addDeletes(writeEqualityDelete("eq-grp", "grp", List.of(1, 4))).commit();
        FileScanTask task = tasks().get(0);
        IcebergDeleteCache cache = new IcebergDeleteCache(1, IcebergDeleteCache.MAX_TOTAL_SIZE, 1);
        io.failDeleteOpenNumber(2);
        org.apache.iceberg.data.GenericDeleteFilter filter =
                IcebergFileRecordReader.newDeleteFilter(io, task, SCHEMA, SCHEMA, cache);
        try {
            filter.filter(CloseableIterable.empty());
            Assert.fail("the injected failure must surface");
        } catch (RuntimeException expected) {
            // the injected failure on the second delete file
        }
        Assert.assertEquals(0, cache.sharedSets());
        try {
            filter.filter(CloseableIterable.empty());
            Assert.fail("a filter whose load failed must not answer from a partial list");
        } catch (IllegalStateException expected) {
            // refused
        }
    }

    /**
     * A shared set is looked up by its files and key. A location may contain any character, so one file's location can
     * read like the list of several others; it must still get a set of its own, or its readers apply the wrong deletes.
     */
    @Test
    public void aLocationThatReadsLikeAListOfFilesGetsItsOwnSet() throws Exception {
        Schema key = SCHEMA.select("id");
        List<DeleteFile> merged = new ArrayList<>();
        for (int j = 0; j <= IcebergDeleteCache.MAX_SHARED_SETS_PER_GROUP; j++) {
            List<Long> keys = new ArrayList<>();
            for (long k = 0; k < 10; k++) {
                keys.add(10 * k + j);
            }
            merged.add(writeEqualityDelete("sep-" + j, "id", keys));
        }
        merged.sort(Comparator.comparing(DeleteFile::location));
        String joined = String.join("|", merged.stream().map(DeleteFile::location).toList());
        File oddFile = new File(joined);
        Assert.assertTrue(oddFile.getParentFile().mkdirs() || oddFile.getParentFile().exists());
        DeleteFile odd = writeEqualityDeleteAt(oddFile, "id", List.of(7L));
        Assert.assertEquals("the file must be named like the list", joined, odd.location());

        IcebergDeleteCache cache = sharingCache(1);
        SharedEqualityDeletes first = new SharedEqualityDeletes();
        SharedEqualityDeletes second = new SharedEqualityDeletes();
        try {
            cache.newLoader(this::openDelete, first).loadEqualityDeletes(merged, key);
            cache.newLoader(this::openDelete, second).loadEqualityDeletes(List.of(odd), key);
            Assert.assertEquals("two different sets", 2, cache.sharedSetBuilds());
            Predicate<org.apache.iceberg.StructLike> deleted = second.isDeleted(key);
            Assert.assertTrue("7 is the one key of the odd file", deleted.test(keyRecord(key, 7)));
            Assert.assertFalse("0 is deleted by the listed files only", deleted.test(keyRecord(key, 0)));
        } finally {
            first.close();
            second.close();
        }
    }

    private InputFile openDelete(DeleteFile deleteFile) {
        return io.newInputFile(deleteFile.location(), deleteFile.fileSizeInBytes());
    }

    private static Record keyRecord(Schema key, long id) {
        Record record = GenericRecord.create(key);
        record.setField("id", id);
        return record;
    }

    private static IcebergDeleteCache sharingCache(long minRows) {
        return new IcebergDeleteCache(IcebergDeleteCache.MAX_ENTRY_SIZE, IcebergDeleteCache.MAX_TOTAL_SIZE, minRows);
    }

    private List<FileScanTask> dataFilesWithOneLargeDelete() throws Exception {
        appendDataFiles();
        List<Long> ids = new ArrayList<>();
        for (long k = 0; k < LARGE_KEYS; k++) {
            ids.add(10 * k);
        }
        table.newRowDelta().addDeletes(writeEqualityDelete("eq-id", "id", ids)).commit();
        List<FileScanTask> tasks = tasks();
        Assert.assertEquals(DATA_FILES, tasks.size());
        for (FileScanTask task : tasks) {
            Assert.assertEquals("the delete must apply to every data file", 1, task.deletes().size());
        }
        return tasks;
    }

    private List<FileScanTask> cdcStaircase(int commits) throws Exception {
        for (int c = 0; c < commits; c++) {
            List<Long> ids = new ArrayList<>();
            for (long i = 0; i < 100; i++) {
                ids.add(c * 100L + i);
            }
            List<Long> keys = new ArrayList<>();
            for (int earlier = 0; earlier < c; earlier++) {
                keys.add(earlier * 100L + c);
            }
            keys.add(c * 100L + 50);
            table.newRowDelta().addRows(writeDataFile("cdc-" + c, ids))
                    .addDeletes(writeEqualityDelete("cdc-eq-" + c, "id", keys)).commit();
        }
        return tasks();
    }

    /** Row {@code i} of commit {@code p} is deleted by each later commit {@code c} that names it, i.e. when p < i. */
    private static Set<Long> cdcExpected(int commits) {
        Set<Long> live = new TreeSet<>();
        for (int p = 0; p < commits; p++) {
            for (int i = 0; i < 100; i++) {
                boolean deleted = i > p && i < commits;
                if (!deleted) {
                    live.add(p * 100L + i);
                }
            }
        }
        return live;
    }

    /** The builds one reader at a time makes: per data file, one per large file, or one merged past the limit. */
    private static int staircaseBuilds(List<FileScanTask> tasks) {
        int builds = 0;
        for (FileScanTask task : tasks) {
            int large = task.deletes().size();
            builds += large > IcebergDeleteCache.MAX_SHARED_SETS_PER_GROUP ? 1 : large;
        }
        return builds;
    }

    private static long withLarge(List<FileScanTask> tasks, long minRows) {
        return tasks.stream().filter(task -> task.deletes().stream().anyMatch(d -> d.recordCount() >= minRows)).count();
    }

    private static int distinctDeletes(List<FileScanTask> tasks) {
        Set<String> locations = new HashSet<>();
        tasks.forEach(task -> task.deletes().forEach(delete -> locations.add(delete.location())));
        return locations.size();
    }

    private static Set<Long> liveIds(LongPredicate deleted) {
        Set<Long> live = new TreeSet<>();
        for (long id = 0; id < (long) DATA_FILES * ROWS_PER_FILE; id++) {
            if (!deleted.test(id)) {
                live.add(id);
            }
        }
        return live;
    }

    private static int grp(long id) {
        return (int) (id % 7);
    }

    private CloseableIterable<Record> openStandardRead(FileScanTask task, IcebergDeleteCache cache) {
        InputFile inFile = io.newInputFile(task.file().location(), task.file().fileSizeInBytes());
        return IcebergFileRecordReader.openStandardRead(io, inFile, task, SCHEMA, SCHEMA, cache);
    }

    private List<CloseableIterable<Record>> openAll(List<FileScanTask> tasks, IcebergDeleteCache cache) {
        List<CloseableIterable<Record>> open = new ArrayList<>();
        for (FileScanTask task : tasks) {
            open.add(openStandardRead(task, cache));
        }
        return open;
    }

    private static Set<Long> idsOf(List<CloseableIterable<Record>> open) {
        Set<Long> ids = new TreeSet<>();
        for (CloseableIterable<Record> rows : open) {
            for (Record row : rows) {
                ids.add((Long) row.getField("id"));
            }
        }
        return ids;
    }

    private static void closeAll(List<CloseableIterable<Record>> open) throws Exception {
        for (CloseableIterable<Record> rows : open) {
            rows.close();
        }
    }

    private Set<Long> readAll(List<FileScanTask> tasks, IcebergDeleteCache cache) throws Exception {
        Set<Long> ids = new TreeSet<>();
        for (FileScanTask task : tasks) {
            try (CloseableIterable<Record> rows = openStandardRead(task, cache)) {
                for (Record row : rows) {
                    Assert.assertTrue("a row read twice: " + row, ids.add((Long) row.getField("id")));
                }
            }
        }
        return ids;
    }

    private List<FileScanTask> tasks() throws Exception {
        List<FileScanTask> tasks = new ArrayList<>();
        try (CloseableIterable<FileScanTask> planned = table.newScan().planFiles()) {
            planned.forEach(tasks::add);
        }
        return tasks;
    }

    /** Appends the data files in one commit, as each commit costs the local file system several process forks. */
    private void appendDataFiles() throws Exception {
        AppendFiles append = table.newAppend();
        for (int f = 0; f < DATA_FILES; f++) {
            List<Long> ids = new ArrayList<>();
            for (long i = 0; i < ROWS_PER_FILE; i++) {
                ids.add((long) f * ROWS_PER_FILE + i);
            }
            append.appendFile(writeDataFile("part-" + f, ids));
        }
        append.commit();
    }

    private DataFile writeDataFile(String name, List<Long> ids) throws Exception {
        File file = new File(warehouse, "data/" + name + ".parquet");
        Assert.assertTrue(file.getParentFile().mkdirs() || file.getParentFile().exists());
        FileAppender<Record> appender = Parquet.write(org.apache.iceberg.Files.localOutput(file)).schema(SCHEMA)
                .createWriterFunc(GenericParquetWriter::create).build();
        GenericRecord template = GenericRecord.create(SCHEMA);
        try (FileAppender<Record> writer = appender) {
            for (long id : ids) {
                Record record = template.copy();
                record.setField("id", id);
                record.setField("grp", grp(id));
                writer.add(record);
            }
        }
        return DataFiles.builder(PartitionSpec.unpartitioned()).withInputFile(org.apache.iceberg.Files.localInput(file))
                .withMetrics(appender.metrics()).withFormat(FileFormat.PARQUET).build();
    }

    private DeleteFile writeEqualityDelete(String name, String column, List<?> keys) throws Exception {
        return writeEqualityDeleteAt(new File(warehouse, "deletes/" + name + ".parquet"), column, keys);
    }

    private DeleteFile writeEqualityDeleteAt(File file, String column, List<?> keys) throws Exception {
        Schema deleteSchema = SCHEMA.select(column);
        Assert.assertTrue(file.getParentFile().mkdirs() || file.getParentFile().exists());
        EqualityDeleteWriter<Record> writer = Parquet.writeDeletes(org.apache.iceberg.Files.localOutput(file))
                .forTable(table).rowSchema(deleteSchema).createWriterFunc(GenericParquetWriter::create)
                .equalityFieldIds(List.of(SCHEMA.findField(column).fieldId())).overwrite().buildEqualityWriter();
        GenericRecord template = GenericRecord.create(deleteSchema);
        try (EqualityDeleteWriter<Record> open = writer) {
            for (Object key : keys) {
                Record row = template.copy();
                row.setField(column, key);
                open.write(row);
            }
        }
        return writer.toDeleteFile();
    }

    /** Fails chosen opens of delete files, which all live under {@code deletes/}. */
    private static final class FailingFileIO implements FileIO {
        private final FileIO delegate;
        private final AtomicInteger deleteOpens = new AtomicInteger();
        private volatile Predicate<Integer> failOpen = n -> false;

        FailingFileIO(FileIO delegate) {
            this.delegate = delegate;
        }

        /** The first {@code count} opens of a delete file fail. */
        void failDeleteOpens(int count) {
            deleteOpens.set(0);
            failOpen = n -> n <= count;
        }

        /** Only the {@code number}th open of a delete file fails. */
        void failDeleteOpenNumber(int number) {
            deleteOpens.set(0);
            failOpen = n -> n == number;
        }

        /** @return the opens of delete files since the last failure was set up */
        int deleteOpens() {
            return deleteOpens.get();
        }

        private InputFile maybeFailing(String path, InputFile file) {
            if (!path.contains("/deletes/") || !failOpen.test(deleteOpens.incrementAndGet())) {
                return file;
            }
            return new InputFile() {
                @Override
                public long getLength() {
                    return file.getLength();
                }

                @Override
                public SeekableInputStream newStream() {
                    throw new org.apache.iceberg.exceptions.RuntimeIOException("injected failure opening %s", path);
                }

                @Override
                public String location() {
                    return file.location();
                }

                @Override
                public boolean exists() {
                    return file.exists();
                }
            };
        }

        @Override
        public InputFile newInputFile(String path) {
            return maybeFailing(path, delegate.newInputFile(path));
        }

        @Override
        public InputFile newInputFile(String path, long length) {
            return maybeFailing(path, delegate.newInputFile(path, length));
        }

        @Override
        public OutputFile newOutputFile(String path) {
            return delegate.newOutputFile(path);
        }

        @Override
        public void deleteFile(String path) {
            delegate.deleteFile(path);
        }

        @Override
        public Map<String, String> properties() {
            return new HashMap<>(delegate.properties());
        }
    }
}
