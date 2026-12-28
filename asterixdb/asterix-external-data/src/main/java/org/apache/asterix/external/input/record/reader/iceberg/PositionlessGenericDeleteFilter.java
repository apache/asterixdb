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

import java.util.function.Predicate;

import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.data.DeleteLoader;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.DeleteCounter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;

/**
 * A {@link org.apache.iceberg.data.DeleteFilter} over generic {@link Record}s whose required schema never contains the
 * synthetic {@code _pos} (row position) column.
 * <p>
 * This exists because {@link org.apache.iceberg.data.GenericDeleteFilter} hard-codes {@code needRowPosCol = true}, and
 * {@code _pos} is not a column of the Parquet file: it is synthesized by Iceberg's own reader stack. The variant-pruned
 * reader derives its physical projection with {@code ParquetSchemaUtil.pruneColumns}, which can only resolve field ids
 * that actually exist in the file, so a required schema carrying {@code _pos} cannot be read by it at all. Suppressing
 * the column is what lets the pruned read be used on a file that has position deletes or a deletion vector.
 * <p>
 * The positions are not lost — they are obtained the other way round. {@link VariantProjectedParquetReader} takes the
 * {@link org.apache.iceberg.deletes.PositionDeleteIndex} from {@link #deletedRowPositions()} and skips against it
 * directly, using each row group's file-absolute first row index. That is strictly better than materializing a
 * position column: nothing is read, nothing is decoded, and no arithmetic derives a position that the file format
 * already records.
 * <p>
 * Consequently {@link #pos(Record)} is unreachable and throws. Any caller that reaches it has routed a position-delete
 * task into {@code DeleteFilter.filter(..)}, which would otherwise silently dereference a null position accessor; a
 * loud failure there is the point.
 */
final class PositionlessGenericDeleteFilter extends org.apache.iceberg.data.DeleteFilter<Record> {

    private final FileIO io;
    private final InternalRecordWrapper asStructLike;
    private final IcebergDeleteCache deleteCache;
    private final SharedEqualityDeletes shared = new SharedEqualityDeletes();
    private Predicate<Record> eqDeletedRows;

    PositionlessGenericDeleteFilter(FileIO io, FileScanTask task, Schema tableSchema, Schema requestedSchema) {
        this(io, task, tableSchema, requestedSchema, null);
    }

    /**
     * @param deleteCache the scan's delete files already loaded on this node; {@code null} loads them afresh
     */
    PositionlessGenericDeleteFilter(FileIO io, FileScanTask task, Schema tableSchema, Schema requestedSchema,
            IcebergDeleteCache deleteCache) {
        super(task.file().location(), task.deletes(), tableSchema,
                NestedDeleteKeys.addMissing(task, tableSchema, requestedSchema), new DeleteCounter(), false);
        this.io = io;
        this.asStructLike = new InternalRecordWrapper(requiredSchema().asStruct());
        this.deleteCache = deleteCache;
    }

    @Override
    protected long pos(Record record) {
        throw new UnsupportedOperationException(
                "row positions are applied from the deletion bitmap, not from a _pos column");
    }

    @Override
    protected StructLike asStructLike(Record record) {
        return asStructLike.wrap(record);
    }

    @Override
    protected InputFile getInputFile(String location) {
        return io.newInputFile(location);
    }

    @Override
    protected InputFile loadInputFile(DeleteFile deleteFile) {
        return io.newInputFile(deleteFile.location(), deleteFile.fileSizeInBytes());
    }

    @Override
    protected DeleteLoader newDeleteLoader() {
        return deleteCache != null ? deleteCache.newLoader(this::loadInputFile, shared)
                : new FixedKeySafeDeleteLoader(this::loadInputFile);
    }

    /**
     * Iceberg's check of the equality deletes, plus the cache's shared sets, which this takes on the first call and
     * holds until {@link #releaseSharedDeletes()}.
     */
    @Override
    public Predicate<Record> eqDeletedRowFilter() {
        if (eqDeletedRows == null) {
            shared.checkNotFailed();
            Predicate<Record> iceberg;
            try {
                iceberg = super.eqDeletedRowFilter();
            } catch (RuntimeException | Error e) {
                shared.closeAfterFailure();
                throw e;
            }
            if (shared.isEmpty()) {
                eqDeletedRows = iceberg;
            } else {
                Predicate<StructLike> deleted = shared.isDeleted(requiredSchema());
                eqDeletedRows = iceberg.and(record -> !deleted.test(asStructLike(record)));
            }
        }
        return eqDeletedRows;
    }

    /** @return {@code rows}, giving the shared delete sets back when it is closed */
    <T> CloseableIterable<T> releasingSharedDeletes(CloseableIterable<T> rows) {
        if (shared.isEmpty()) {
            return rows;
        }
        return CloseableIterable.combine(rows, () -> {
            try {
                rows.close();
            } finally {
                shared.close();
            }
        });
    }

    void releaseSharedDeletes() {
        shared.close();
    }
}
