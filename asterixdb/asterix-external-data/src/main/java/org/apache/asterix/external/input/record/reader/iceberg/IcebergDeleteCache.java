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
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;

import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.DeleteLoader;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeSet;

/**
 * Delete files loaded once per scan on a node rather than once per data file they apply to.
 * <p>
 * An equality delete applies to every data file of its partition written before it, so without a cache each of those
 * data files reloads it: a table with a handful of delete files costs a remote read and a rebuilt set per data file.
 * One instance is shared by every reader of a scan on a node, the same way Iceberg's executor-wide delete cache is
 * shared by concurrently running tasks: the loaded values are only read after they are built.
 * <p>
 * Entries are kept for the lifetime of the scan. A delete file whose estimated in-memory size exceeds
 * {@link #MAX_ENTRY_SIZE}, or that would take the scan past {@link #MAX_TOTAL_SIZE}, is loaded the uncached way, and
 * so is an equality delete keyed on a field inside a struct, whose loaded rows are not safe to share.
 * <p>
 * Sharing the rows still leaves each reader building a set of its own from them, so the partitions of a node reading
 * data files a large equality delete applies to would hold one copy of its set each. An equality delete file of at
 * least {@link #SHARED_SET_MIN_ROWS} rows is therefore built into a set once per node and shared by its readers
 * through {@link SharedEqualityDeletes}. Smaller files keep Iceberg's merged set per reader: checking a row against one
 * set per delete file costs a lookup per file, which on many small files is far slower than merging them, and their
 * sets are small. For the same reason, when more than {@link #MAX_SHARED_SETS_PER_GROUP} large files apply to a data
 * file, they share one set merged over exactly those files. A shared set is held while any reader uses it, whatever its
 * size, since each of those readers would otherwise build its own copy, and dropped with the last of them. It is built
 * from rows loaded through this cache, so building it again later reads nothing the merged sets would not, and keeping
 * sets out of the budget leaves it to the rows, which are the ones that save a read.
 */
final class IcebergDeleteCache {

    static final long MAX_ENTRY_SIZE = 64L * 1024 * 1024;
    static final long MAX_TOTAL_SIZE = 128L * 1024 * 1024;
    static final long SHARED_SET_MIN_ROWS = 100_000;
    // a lookup per shared set per row: past a handful, one merged set is cheaper per row than many
    static final int MAX_SHARED_SETS_PER_GROUP = 4;

    private final long maxEntrySize;
    private final long maxTotalSize;
    private final long sharedSetMinRows;
    private final ConcurrentMap<String, Entry> entries = new ConcurrentHashMap<>();
    private final ConcurrentMap<SetKey, SetEntry> sets = new ConcurrentHashMap<>();
    private final AtomicLong cachedSize = new AtomicLong();
    private final AtomicInteger setBuilds = new AtomicInteger();

    IcebergDeleteCache() {
        this(MAX_ENTRY_SIZE, MAX_TOTAL_SIZE);
    }

    IcebergDeleteCache(long maxEntrySize, long maxTotalSize) {
        this(maxEntrySize, maxTotalSize, SHARED_SET_MIN_ROWS);
    }

    IcebergDeleteCache(long maxEntrySize, long maxTotalSize, long sharedSetMinRows) {
        this.maxEntrySize = maxEntrySize;
        this.maxTotalSize = maxTotalSize;
        this.sharedSetMinRows = sharedSetMinRows;
    }

    /**
     * @param loadInputFile opens a delete file
     * @param shared receives the shared sets the loader takes for the data file; the caller gives them back by closing
     *        it
     * @return a delete loader reading through this cache
     */
    DeleteLoader newLoader(Function<DeleteFile, InputFile> loadInputFile, SharedEqualityDeletes shared) {
        return new FixedKeySafeDeleteLoader(loadInputFile) {
            // Iceberg asks this before it looks the file up, so the total budget is not applied here: a file already
            // in the cache is served from it however full the cache is, and a miss that does not fit is loaded
            // uncached in getOrLoad.
            @Override
            protected boolean canCache(long size) {
                return size <= maxEntrySize;
            }

            @Override
            protected <V> V getOrLoad(String key, Supplier<V> valueSupplier, long valueSize) {
                return IcebergDeleteCache.this.getOrLoad(key, valueSupplier, valueSize);
            }

            // The rows Iceberg loads for an equality delete keyed on a field inside a struct all read that struct
            // through one shared wrapper, which every read re-points, so readers sharing them concurrently see each
            // other's values and keep rows that are deleted. Those files are loaded per reader instead.
            // The large files of the group go to the shared sets and are left out of the set returned to Iceberg.
            @Override
            public StructLikeSet loadEqualityDeletes(Iterable<DeleteFile> deleteFiles, Schema projection) {
                if (hasStructField(projection)) {
                    return new FixedKeySafeDeleteLoader(loadInputFile).loadEqualityDeletes(deleteFiles, projection);
                }
                List<DeleteFile> merged = new ArrayList<>();
                List<DeleteFile> large = new ArrayList<>();
                for (DeleteFile deleteFile : deleteFiles) {
                    (deleteFile.recordCount() >= sharedSetMinRows ? large : merged).add(deleteFile);
                }
                if (large.size() > MAX_SHARED_SETS_PER_GROUP) {
                    large.sort(Comparator.comparing(DeleteFile::location));
                    acquireSet(large, projection, files -> super.loadEqualityDeletes(files, projection), shared);
                } else {
                    for (DeleteFile deleteFile : large) {
                        acquireSet(List.of(deleteFile), projection,
                                files -> super.loadEqualityDeletes(files, projection), shared);
                    }
                }
                return super.loadEqualityDeletes(merged, projection);
            }
        };
    }

    private static boolean hasStructField(Schema schema) {
        return schema.columns().stream().anyMatch(field -> field.type().isStructType());
    }

    int size() {
        return entries.size();
    }

    long cachedSize() {
        return cachedSize.get();
    }

    /** @return the shared sets readers hold now */
    int sharedSets() {
        return sets.size();
    }

    /** @return how many shared sets have been built, retries of failed builds included */
    int sharedSetBuilds() {
        return setBuilds.get();
    }

    /**
     * The files a shared set is built from and the key it compares, as values: joining them into one string would let a
     * location containing the separator name a different set.
     */
    private record SetKey(List<String> locations, Types.StructType keyType) {
    }

    /** A shared set being built or built, and the readers holding it. */
    private static final class SetEntry {
        final FutureTask<SharedEqualityDeletes.KeySet> task;
        // only read and written inside a compute on the entry's key, which serializes it
        int readers;

        SetEntry(FutureTask<SharedEqualityDeletes.KeySet> task) {
            this.task = task;
        }
    }

    /**
     * Takes the shared set merged over {@code deleteFiles}, building it with {@code build} if no reader on the node
     * holds it, and records it in {@code shared} to be given back when the reader closes it.
     * <p>
     * Finding or inserting the entry and counting this reader are one step, so a reader giving the set back at the
     * same moment cannot drop it in between. Readers asking for a set another reader is building wait for that build
     * instead of repeating it. A failed build is dropped and its failure reaches every reader waiting on it, none of
     * which keeps a reference; the next reader builds it again.
     *
     * @param build builds the set the way the cache's loader merges any files, so its rows come through the cache
     */
    private void acquireSet(List<DeleteFile> deleteFiles, Schema projection,
            Function<List<DeleteFile>, StructLikeSet> build, SharedEqualityDeletes shared) {
        // A file is read with one key per scan, but keying on the key too means a set is never handed to a reader
        // comparing a different one.
        List<String> locations = new ArrayList<>(deleteFiles.size());
        for (DeleteFile deleteFile : deleteFiles) {
            locations.add(deleteFile.location());
        }
        SetKey key = new SetKey(List.copyOf(locations), projection.asStruct());
        SetEntry entry = sets.compute(key, (k, existing) -> {
            SetEntry current = existing;
            if (current == null) {
                current = new SetEntry(new FutureTask<>(() -> {
                    setBuilds.incrementAndGet();
                    return SharedEqualityDeletes.KeySet.of(build.apply(deleteFiles), projection);
                }));
            }
            current.readers++;
            return current;
        });
        // only the first caller runs the build; the others return at once and wait in get()
        entry.task.run();
        try {
            shared.add(projection, entry.task.get(), () -> releaseSet(key, entry));
        } catch (InterruptedException e) {
            releaseSet(key, entry);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while loading delete files " + key, e);
        } catch (ExecutionException e) {
            discardSet(key, entry);
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException("failed to load delete files " + key, cause);
        }
    }

    /** Gives a reader's hold on a set back; the set is dropped with its last reader. */
    private void releaseSet(SetKey key, SetEntry entry) {
        sets.computeIfPresent(key, (k, current) -> {
            if (current != entry) {
                return current;
            }
            current.readers--;
            return current.readers > 0 ? current : null;
        });
    }

    /** Drops a set whose build failed, so that the next reader builds it again. */
    private void discardSet(SetKey key, SetEntry entry) {
        sets.remove(key, entry);
    }

    /** A load in progress or done, and whether it holds its share of the total budget. */
    private static final class Entry {
        final FutureTask<Object> task;
        // written by the reader that inserted the entry, before it runs the load, so every reader that sees the
        // load's outcome sees this too
        volatile boolean counted;

        Entry(FutureTask<Object> task) {
            this.task = task;
        }
    }

    /**
     * Claims {@code size} of the total budget, or nothing when it does not fit. Checking the total and then adding to
     * it as two steps let every reader that missed at the same moment pass the check, so concurrent misses overran the
     * budget many times over.
     */
    private boolean reserve(long size) {
        long current;
        do {
            current = cachedSize.get();
            if (current + size > maxTotalSize) {
                return false;
            }
        } while (!cachedSize.compareAndSet(current, current + size));
        return true;
    }

    /** Removes {@code entry} if it is still the one cached for {@code key}, handing back the space it holds once. */
    private void evict(String key, Entry entry, long valueSize) {
        if (entries.remove(key, entry) && entry.counted) {
            cachedSize.addAndGet(-valueSize);
        }
    }

    // The load runs outside any map lock so that readers of other delete files are not held up, and a reader asking
    // for a file another reader is loading waits for that load instead of repeating it. Only the reader that inserted
    // the entry claims space: readers racing on the same file used to each claim it first, so their passing claims
    // could make the budget look full and send a fitting file, or a second copy of this one, down the uncached path.
    // An entry that does not fit still serves the readers already waiting on it and is then dropped. A failed load is
    // not kept, so the next reader retries it.
    @SuppressWarnings("unchecked")
    private <V> V getOrLoad(String key, Supplier<V> valueSupplier, long valueSize) {
        Entry entry = entries.get(key);
        if (entry == null) {
            Entry created = new Entry(new FutureTask<>(valueSupplier::get));
            entry = entries.putIfAbsent(key, created);
            if (entry == null) {
                entry = created;
                created.counted = reserve(valueSize);
                created.task.run();
                if (!created.counted) {
                    evict(key, created, valueSize);
                }
            }
        }
        try {
            return (V) entry.task.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while loading delete file " + key, e);
        } catch (ExecutionException e) {
            evict(key, entry, valueSize);
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException("failed to load delete file " + key, cause);
        }
    }
}
