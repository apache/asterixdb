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

import java.io.Closeable;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.function.Predicate;

import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeSet;
import org.apache.iceberg.util.StructProjection;

import it.unimi.dsi.fastutil.longs.LongOpenHashSet;

/**
 * The equality delete sets that one reader takes from {@link IcebergDeleteCache} for one data file, and gives back when
 * it is done with that file.
 * <p>
 * Iceberg merges every equality delete file that applies to a data file into one set per reader, so readers of the
 * same delete file each hold a copy of it. The large delete files are instead taken here as sets built once per node,
 * and a row is deleted when its key is in any of them, in addition to Iceberg's own check of the remaining files. A
 * row's key is in the merged set exactly when it is in one of the sets merged into it, so the two give the same answer.
 * <p>
 * Used by the one reader that owns the data file, so it needs no synchronization of its own.
 */
final class SharedEqualityDeletes implements Closeable {

    private final List<Schema> keySchemas = new ArrayList<>();
    private final List<KeySet> sets = new ArrayList<>();
    private final List<Runnable> releases = new ArrayList<>();
    private boolean closed;
    private boolean failed;

    /**
     * @param keySchema the key the rows of {@code set} are made of, as Iceberg projects it for the delete file
     * @param release gives the set back to the cache; called once, on {@link #close()}
     */
    void add(Schema keySchema, KeySet set, Runnable release) {
        keySchemas.add(keySchema);
        sets.add(set);
        releases.add(release);
    }

    boolean isEmpty() {
        return sets.isEmpty();
    }

    /**
     * @param requiredSchema the layout of the rows that will be tested
     * @return whether a row is deleted by one of the sets taken so far
     */
    Predicate<StructLike> isDeleted(Schema requiredSchema) {
        int count = sets.size();
        KeySet[] deleteSets = sets.toArray(new KeySet[count]);
        StructProjection[] keys = new StructProjection[count];
        // Iceberg builds the same projections before this runs, so this is not expected to fail; if it did, nothing
        // else would give back the sets already taken.
        try {
            for (int i = 0; i < count; i++) {
                keys[i] = StructProjection.create(requiredSchema, keySchemas.get(i));
            }
        } catch (RuntimeException | Error e) {
            closeAfterFailure();
            throw e;
        }
        return row -> {
            for (int i = 0; i < deleteSets.length; i++) {
                if (deleteSets[i].contains(keys[i].wrap(row))) {
                    return true;
                }
            }
            return false;
        };
    }

    /**
     * Drops the rows deleted by the sets taken so far, and gives the sets back once {@code rows} is closed.
     *
     * @param rows what Iceberg's own delete filter returned, every set this data file needs already taken
     */
    <T> CloseableIterable<T> applyTo(CloseableIterable<T> rows, Schema requiredSchema,
            Function<T, StructLike> asStructLike) {
        if (isEmpty()) {
            return rows;
        }
        Predicate<StructLike> deleted = isDeleted(requiredSchema);
        CloseableIterable<T> kept = CloseableIterable.filter(rows, row -> !deleted.test(asStructLike.apply(row)));
        return CloseableIterable.combine(kept, () -> {
            try {
                kept.close();
            } finally {
                close();
            }
        });
    }

    /**
     * Gives every set back after loading this data file's deletes failed, and makes later loads for it fail too: Iceberg
     * records its list of delete sets before loading them, so asking its filter again would return the partial list
     * and keep rows that are deleted.
     */
    void closeAfterFailure() {
        failed = true;
        close();
    }

    /** @throws IllegalStateException if loading this data file's deletes has already failed */
    void checkNotFailed() {
        if (failed) {
            throw new IllegalStateException("loading the equality deletes of this data file has already failed");
        }
    }

    /** Gives every set back to the cache. Safe to call more than once. */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        for (Runnable release : releases) {
            release.run();
        }
    }

    /** The keys of one shared set, in the form readers test them in. */
    interface KeySet {

        /** @param key a row projected onto the set's key */
        boolean contains(StructLike key);

        /**
         * @param set the merged set Iceberg builds for the key
         * @return {@code set} in the most compact form that decides as it does: a key of one {@code int} or
         *         {@code long} column as primitive values, any other key as Iceberg's set
         */
        static KeySet of(StructLikeSet set, Schema keySchema) {
            return isIntegral(keySchema) ? IntegralKeys.of(set) : new StructKeys(set);
        }
    }

    static final class StructKeys implements KeySet {
        private final StructLikeSet set;

        StructKeys(StructLikeSet set) {
            this.set = set;
        }

        @Override
        public boolean contains(StructLike key) {
            return set.contains(key);
        }
    }

    /**
     * An {@code int} or {@code long} key held as primitive longs, a fraction of the heap of Iceberg's set, which keeps
     * each key as a row in a wrapper in a hash node. Iceberg compares these keys by their value, with a null equal only
     * to a null, and so does this. Dates and timestamps are held as ints and longs too but are left to Iceberg's set,
     * which converts them.
     */
    static final class IntegralKeys implements KeySet {
        private final LongOpenHashSet values;
        private final boolean hasNull;

        private IntegralKeys(LongOpenHashSet values, boolean hasNull) {
            this.values = values;
            this.hasNull = hasNull;
        }

        static IntegralKeys of(StructLikeSet set) {
            LongOpenHashSet values = new LongOpenHashSet(set.size());
            boolean hasNull = false;
            for (StructLike row : set) {
                Object value = row.get(0, Object.class);
                if (value == null) {
                    hasNull = true;
                } else {
                    values.add(((Number) value).longValue());
                }
            }
            return new IntegralKeys(values, hasNull);
        }

        @Override
        public boolean contains(StructLike key) {
            Object value = key.get(0, Object.class);
            return value == null ? hasNull : values.contains(((Number) value).longValue());
        }
    }

    static boolean isIntegral(Schema keySchema) {
        List<Types.NestedField> columns = keySchema.columns();
        if (columns.size() != 1) {
            return false;
        }
        Type.TypeID type = columns.get(0).type().typeId();
        return type == Type.TypeID.INTEGER || type == Type.TypeID.LONG;
    }
}
