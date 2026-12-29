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
package org.apache.hyracks.storage.am.lsm.btree.column.impls.lsm;

import java.util.List;

import org.apache.hyracks.api.dataflow.value.IBinaryComparatorFactory;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.IIOManager;
import org.apache.hyracks.control.common.controllers.NCConfig;
import org.apache.hyracks.storage.am.common.api.IExtendedModificationOperationCallback;
import org.apache.hyracks.storage.am.common.api.ITreeIndexFrameFactory;
import org.apache.hyracks.storage.am.lsm.btree.column.api.IColumnManager;
import org.apache.hyracks.storage.am.lsm.btree.column.api.IColumnMetadata;
import org.apache.hyracks.storage.am.lsm.btree.column.api.projection.IColumnTupleProjector;
import org.apache.hyracks.storage.am.lsm.btree.column.cloud.IColumnIndexDiskCacheManager;
import org.apache.hyracks.storage.am.lsm.btree.column.utils.ColumnUtil;
import org.apache.hyracks.storage.am.lsm.btree.impls.LSMBTree;
import org.apache.hyracks.storage.am.lsm.btree.impls.LSMBTreeBatchPointSearchCursor;
import org.apache.hyracks.storage.am.lsm.btree.impls.LSMBTreeRangeSearchCursor;
import org.apache.hyracks.storage.am.lsm.common.api.IComponentMetadata;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMComponent;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMComponent.ComponentState;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMDiskComponent;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMDiskComponentFactory;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIOOperationCallbackFactory;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIOOperationScheduler;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIndexFileManager;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIndexOperationContext;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMMemoryComponent;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMMergePolicy;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMOperationTracker;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMPageWriteCallbackFactory;
import org.apache.hyracks.storage.am.lsm.common.api.IVirtualBufferCache;
import org.apache.hyracks.storage.am.lsm.common.impls.AbstractLSMIndexOperationContext;
import org.apache.hyracks.storage.am.lsm.common.impls.LSMTreeIndexAccessor.ICursorFactory;
import org.apache.hyracks.storage.common.IIndexAccessParameters;
import org.apache.hyracks.storage.common.IIndexCursorStats;
import org.apache.hyracks.storage.common.buffercache.IBufferCache;
import org.apache.hyracks.storage.common.buffercache.IColumnBufferPool;
import org.apache.hyracks.util.trace.ITracer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class LSMColumnBTree extends LSMBTree {
    private static final Logger LOGGER = LogManager.getLogger();
    private static final ICursorFactory CURSOR_FACTORY = LSMColumnBTreeSearchCursor::new;
    private final IColumnManager columnManager;
    private final IColumnIndexDiskCacheManager diskCacheManager;
    private final ILSMDiskComponentFactory mergeComponentFactory;
    private final IColumnBufferPool columnBufferPool;
    /**
     * This column metadata only used during flush and dataset bulkload operations. We cannot have more than one
     * thread to do a flush/dataset bulkload. Do not use it for search/scan. Instead, use the latest component
     * metadata of the operational disk components.
     *
     * @see LSMColumnBTreeOpContext#createProjectionInfo()
     */
    private volatile IColumnMetadata columnMetadata;

    public LSMColumnBTree(NCConfig storageConfig, IIOManager ioManager, List<IVirtualBufferCache> virtualBufferCaches,
            ITreeIndexFrameFactory interiorFrameFactory, ITreeIndexFrameFactory insertLeafFrameFactory,
            ITreeIndexFrameFactory deleteLeafFrameFactory, IBufferCache diskBufferCache,
            IColumnBufferPool columnBufferPool, ILSMIndexFileManager fileManager,
            ILSMDiskComponentFactory componentFactory, ILSMDiskComponentFactory mergeComponentFactory,
            ILSMDiskComponentFactory bulkloadComponentFactory, int[] bloomFilterKeyFields,
            double bloomFilterFalsePositiveRate, int fieldCount, IBinaryComparatorFactory[] cmpFactories,
            ILSMMergePolicy mergePolicy, ILSMOperationTracker opTracker, ILSMIOOperationScheduler ioScheduler,
            ILSMIOOperationCallbackFactory ioOpCallbackFactory, ILSMPageWriteCallbackFactory pageWriteCallbackFactory,
            int[] btreeFields, ITracer tracer, IColumnManager columnManager, boolean atomic,
            IColumnIndexDiskCacheManager diskCacheManager) throws HyracksDataException {
        super(storageConfig, ioManager, virtualBufferCaches, interiorFrameFactory, insertLeafFrameFactory,
                deleteLeafFrameFactory, diskBufferCache, fileManager, componentFactory, bulkloadComponentFactory, null,
                null, null, bloomFilterKeyFields, bloomFilterFalsePositiveRate, fieldCount, cmpFactories, mergePolicy,
                opTracker, ioScheduler, ioOpCallbackFactory, pageWriteCallbackFactory, true, true, btreeFields, null,
                true, false, tracer, atomic);
        this.columnManager = columnManager;
        this.mergeComponentFactory = mergeComponentFactory;
        this.diskCacheManager = diskCacheManager;
        this.columnBufferPool = columnBufferPool;
    }

    @Override
    public synchronized void activate() throws HyracksDataException {
        super.activate();
    }

    @Override
    protected void completeActivation() throws HyracksDataException {
        if (diskComponents.isEmpty()) {
            columnMetadata = columnManager.activate();
        } else {
            IComponentMetadata componentMetadata = diskComponents.get(0).getMetadata();
            columnMetadata = columnManager.activate(ColumnUtil.getColumnMetadataCopy(componentMetadata));
        }
        diskCacheManager.activate(columnMetadata.getNumberOfColumns(), diskComponents, diskBufferCache);
    }

    /** Called under the operation tracker's lock. */
    @Override
    public void subsumeMergedComponents(ILSMDiskComponent newComponent, List<ILSMComponent> mergedComponents)
            throws HyracksDataException {
        super.subsumeMergedComponents(newComponent, mergedComponents);
        resetSchemaIfNoDiskComponents();
    }

    @Override
    public synchronized void clear() throws HyracksDataException {
        super.clear();
        synchronized (getOperationTracker()) {
            resetSchemaIfNoDiskComponents();
        }
    }

    @Override
    public void abort() throws HyracksDataException {
        boolean flushedColumns;
        synchronized (getOperationTracker()) {
            flushedColumns = hasUncommittedDiskComponents();
        }
        super.abort();
        // every atomic statement aborts what the last one left before it starts, which is mostly nothing
        if (flushedColumns) {
            synchronized (getOperationTracker()) {
                resetSchemaIfNoDiskComponents();
            }
        }
    }

    /**
     * Once no disk component is left, no remaining data has a value in any column the schema still holds, so the
     * schema starts over as it does when activating an index without disk components. Otherwise the next flush would
     * persist every column ever flushed, and each later component would pay for them.
     * <p>
     * Callers hold the operation tracker's lock. A bulk load also writes with this schema but is not tracked by the
     * index, so a load must not run on an index at the same time as a component delete, a clear or an abort.
     */
    private void resetSchemaIfNoDiskComponents() throws HyracksDataException {
        if (!diskComponents.isEmpty()) {
            return;
        }
        int columns = columnMetadata.getNumberOfColumns();
        // A merge or a scan reads every component through the newest component's schema, so a component written with
        // the current column numbering beside one written after a reset would have one field's values read as another's.
        // That rules out a reset while either could still join the index: a flush that already took this schema when it
        // started writing, whose memory component stays flushing until its disk component is added under this lock, or
        // an atomic index's uncommitted components. A flush scheduled but not started would take the new schema, but its
        // state cannot be told apart from one already writing.
        if (isFlushing() || hasUncommittedDiskComponents()) {
            LOGGER.info("keeping the {} columns of {}, which has no disk components left: a flush or an uncommitted "
                    + "component still uses them", columns, this);
            return;
        }
        columnMetadata = columnManager.activate();
        diskCacheManager.schemaReset();
        LOGGER.info("reset the schema of {}, which has no disk components left, dropping its {} columns", this,
                columns);
    }

    private boolean isFlushing() {
        for (ILSMMemoryComponent memoryComponent : memoryComponents) {
            if (memoryComponent.getState() == ComponentState.READABLE_UNWRITABLE_FLUSHING) {
                return true;
            }
        }
        return false;
    }

    @Override
    public LSMColumnBTreeOpContext createOpContext(IIndexAccessParameters iap) {
        int numBloomFilterKeyFields =
                ((LSMColumnBTreeWithBloomFilterDiskComponentFactory) componentFactory).getBloomFilterKeyFields().length;
        IColumnTupleProjector tupleProjector =
                ColumnUtil.getTupleProjector(iap, columnManager.getMergeColumnProjector());
        LSMColumnBTreeOpContext opCtx = new LSMColumnBTreeOpContext(this, memoryComponents, insertLeafFrameFactory,
                deleteLeafFrameFactory, (IExtendedModificationOperationCallback) iap.getModificationCallback(),
                iap.getSearchOperationCallback(), numBloomFilterKeyFields, getTreeFields(), getFilterFields(),
                getHarness(), getFilterCmpFactories(), tracer, tupleProjector);
        opCtx.setParameters(iap.getParameters());
        return opCtx;
    }

    /** The index's column manager; public so that what it records about the index's columns can be published. */
    public IColumnManager getColumnManager() {
        return columnManager;
    }

    protected IColumnMetadata getColumnMetadata() {
        return columnMetadata;
    }

    public int getNumberOfColumns() {
        return columnMetadata.getNumberOfColumns();
    }

    @Override
    protected LSMBTreeRangeSearchCursor createCursor(AbstractLSMIndexOperationContext opCtx,
            boolean returnDeletedTuples, IIndexCursorStats stats) {
        return new LSMColumnBTreeRangeSearchCursor(opCtx, returnDeletedTuples, stats);
    }

    @Override
    public LSMBTreeBatchPointSearchCursor createBatchPointSearchCursor(ILSMIndexOperationContext opCtx) {
        return new LSMColumnBatchPointSearchCursor(opCtx);
    }

    public LSMColumnSampleLivenessSearchCursor createSampleLivenessSearchCursor(ILSMIndexOperationContext opCtx) {
        return new LSMColumnSampleLivenessSearchCursor(opCtx);
    }

    @Override
    public ILSMDiskComponentFactory getMergeComponentFactory() {
        return mergeComponentFactory;
    }

    @Override
    public ICursorFactory getCursorFactory() {
        return CURSOR_FACTORY;
    }

    public IColumnBufferPool getColumnBufferPool() {
        return columnBufferPool;
    }

    @Override
    public IColumnIndexDiskCacheManager getDiskCacheManager() {
        return diskCacheManager;
    }
}
