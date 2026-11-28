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
package org.apache.hyracks.storage.am.lsm.btree.column.impls.btree;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.control.common.controllers.NCConfig;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.storage.am.btree.impls.BTreeNSMBulkLoader;
import org.apache.hyracks.storage.am.btree.impls.BTreeSplitKey;
import org.apache.hyracks.storage.am.common.api.ISplitKey;
import org.apache.hyracks.storage.am.common.api.ITreeIndex;
import org.apache.hyracks.storage.am.common.api.ITreeIndexFrame;
import org.apache.hyracks.storage.am.common.api.ITreeIndexTupleReference;
import org.apache.hyracks.storage.am.common.impls.NodeFrontier;
import org.apache.hyracks.storage.am.lsm.btree.column.api.AbstractColumnTupleWriter;
import org.apache.hyracks.storage.am.lsm.btree.column.api.IColumnWriteMultiPageOp;
import org.apache.hyracks.storage.am.lsm.btree.column.cloud.buffercache.IColumnWriteContext;
import org.apache.hyracks.storage.am.lsm.btree.column.stats.ColumnStorageStats;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIOOperation.LSMIOOperationType;
import org.apache.hyracks.storage.common.ISketchSampler;
import org.apache.hyracks.storage.common.buffercache.CachedPage;
import org.apache.hyracks.storage.common.buffercache.IBufferCache;
import org.apache.hyracks.storage.common.buffercache.ICachedPage;
import org.apache.hyracks.storage.common.buffercache.IColumnBufferPool;
import org.apache.hyracks.storage.common.buffercache.IPageWriteCallback;
import org.apache.hyracks.storage.common.buffercache.context.IBufferCacheWriteContext;
import org.apache.hyracks.storage.common.file.BufferedFileHandle;
import org.apache.hyracks.util.JSONUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.fasterxml.jackson.databind.node.ObjectNode;

public final class ColumnBTreeBulkloader extends BTreeNSMBulkLoader implements IColumnWriteMultiPageOp {
    private static final Logger LOGGER = LogManager.getLogger();
    private final List<CachedPage> columnsPages;
    private final List<ICachedPage> pageZeroSegments; // contains from 1st segment to the last segment of page0
    private final List<CachedPage> tempConfiscatedPages;
    private final ColumnBTreeWriteLeafFrame columnarFrame;
    private final AbstractColumnTupleWriter columnWriter;
    private final ISplitKey lowKey;
    private final IColumnWriteContext columnWriteContext;
    private final int maxColumnsInPageZerothSegment;
    private final IColumnPageZeroWriter.ColumnPageZeroWriterType pageZeroWriterType;
    private final IColumnBufferPool columnBufferPool;
    private final LSMIOOperationType operationType;
    private boolean writerInitialized = false;
    private boolean setLowKey;
    private int tupleCount;
    // reservedBufferCount tracks the number of column buffers currently held by this bulkloader.
    private int reservedBufferCount;
    // Time spent turning rows into columns, and the rows, published when the bulkload ends
    private long transformNanos;
    private long transformedTuples;
    // Time the current add() spent outside the transformation: writing pages and waiting for column buffers
    private long nonTransformNanos;

    // For logging
    private int numberOfLeafNodes;
    private int numberOfPagesInCurrentLeafNode;
    private int maxNumberOfPagesForAColumn;
    private int maxNumberOfPageZeroSegments; // Exclude the zeroth segment
    private int maxNumberOfPagesInALeafNode;
    private int maxTupleCount;
    private int lastRequiredFreeSpace;
    private int sparseLeafsCount;
    private int densePagesCount;

    public ColumnBTreeBulkloader(NCConfig storageConfig, float fillFactor, boolean verifyInput,
            IPageWriteCallback callback, ITreeIndex index, ITreeIndexFrame leafFrame,
            IBufferCacheWriteContext writeContext, ISketchSampler sampler, LSMIOOperationType operationType)
            throws HyracksDataException {
        super(fillFactor, verifyInput, callback, index, leafFrame, sampler, writeContext);
        this.operationType = operationType;
        columnBufferPool = ((ColumnBTree) index).getColumnBufferPool();
        columnsPages = new ArrayList<>();
        pageZeroSegments = new ArrayList<>();
        tempConfiscatedPages = new ArrayList<>();
        columnWriteContext = (IColumnWriteContext) writeContext;
        columnarFrame = (ColumnBTreeWriteLeafFrame) leafFrame;
        columnWriter = columnarFrame.getColumnTupleWriter();
        reservedBufferCount = 0;
        lowKey = new BTreeSplitKey(tupleWriter.createTupleReference());
        lowKey.getTuple().setFieldCount(cmp.getKeyFieldCount());
        setLowKey = true;

        // Writer config
        maxColumnsInPageZerothSegment = storageConfig.getStorageMaxColumnsInZerothSegment();
        pageZeroWriterType = IColumnPageZeroWriter.ColumnPageZeroWriterType
                .valueOf(storageConfig.getStoragePageZeroWriter().toUpperCase());

        // For logging. Starts with 1 for page0
        numberOfPagesInCurrentLeafNode = 1;
        maxNumberOfPagesForAColumn = 0;
        maxNumberOfPagesInALeafNode = 0;
        maxNumberOfPageZeroSegments = 0;
        numberOfLeafNodes = 1;
        maxTupleCount = 0;
        lastRequiredFreeSpace = 0;
        sparseLeafsCount = 0;
        densePagesCount = 0;
    }

    @Override
    public void add(ITupleReference tuple) throws HyracksDataException {
        sampler.addTuple(tuple);
        // One pair of clock reads per row, less what a full leaf or a wait costs, keeps the timing cheap
        long start = System.nanoTime();
        nonTransformNanos = 0;
        // track the number of columns in the current tuple
        columnWriter.updateColumnMetadataForCurrentTuple(tuple);
        ensureWritersInitialized();
        if (isLeafPageFull(tuple)) {
            long writeStart = System.nanoTime();
            writeFullLeafPage();
            confiscateNewLeafPage();
            nonTransformNanos += System.nanoTime() - writeStart;
        }
        //Save the key of the last inserted tuple
        setMinMaxKeys(tuple);
        columnWriter.writeTuple(tuple);
        tupleCount++;
        columnWriter.resetTemporaryBufferForCurrentTuple();
        transformNanos += System.nanoTime() - start - nonTransformNanos;
        transformedTuples++;
    }

    /**
     * Ensures that the column writers are initialized and the correct number of column buffers are reserved.
     * This method is called before any tuples are added.
     */
    private void ensureWritersInitialized() throws HyracksDataException {
        if (!writerInitialized) {
            writerInitialized = true;
            int requiredBuffers = columnWriter.getRequiredTemporaryBuffersCountIncludingCurrentTuple();
            reserveBuffers(requiredBuffers);
            reservedBufferCount = requiredBuffers;
            columnWriter.init(this);
        }
    }

    /**
     * Reserves the specified number of column buffers from the columnBufferPool.
     * If reservation fails, releases any already held buffers and throws an exception.
     */
    private void reserveBuffers(int numBuffers) throws HyracksDataException {
        long waitStart = System.nanoTime();
        try {
            columnBufferPool.reserve(numBuffers);
        } catch (Exception e) {
            // Release any already held buffers before throwing
            releaseBuffers();
            throw HyracksDataException.create(e);
        } finally {
            nonTransformNanos += System.nanoTime() - waitStart;
        }
    }

    private void releaseBuffers() {
        if (reservedBufferCount > 0) {
            columnBufferPool.release(reservedBufferCount);
            reservedBufferCount = 0;
        }
    }

    @Override
    protected ITreeIndexTupleReference createTupleReference() {
        return tupleWriter.createTupleReference();
    }

    /**
     * Determines if the current leaf page is full and needs to be flushed.
     * @param tuple The tuple to be added.
     * @return true if the page is full, false otherwise.
     */
    private boolean isLeafPageFull(ITupleReference tuple) throws HyracksDataException {
        if (tupleCount == 0) {
            return handleFirstTuple();
        }
        if (tupleCount >= columnWriter.getMaxNumberOfTuples()) {
            // Maximum tuple count reached for this leaf page.
            return true;
        }
        if (canCurrentTupleFit(tuple)) {
            int requiredBuffers = columnWriter.getRequiredTemporaryBuffersCountIncludingCurrentTuple();
            return !ensureSufficientBuffers(requiredBuffers);
        }
        // Not enough space for the tuple.
        return true;
    }

    /**
     * Ensures that we have enough column buffers for the required number of columns.
     * Attempts to reserve more buffers if needed.
     * @param requiredColumns The number of columns needed for the current tuple.
     * @return true if sufficient buffers are available or successfully reserved, false otherwise.
     */
    private boolean ensureSufficientBuffers(int requiredColumns) throws HyracksDataException {
        if (reservedBufferCount < requiredColumns) {
            int additionalBuffersNeeded = requiredColumns - reservedBufferCount;
            if (additionalBuffersNeeded > 0) {
                // Try to reserve additional buffers
                boolean reserved = columnBufferPool.tryReserve(additionalBuffersNeeded);
                if (reserved) {
                    reservedBufferCount += additionalBuffersNeeded;
                    return true;
                }
                // Not enough buffers available, do not update reservedBufferCount
                return false;
            }
            // If additionalBuffersNeeded == 0, we already have enough
            return true;
        }
        return true;
    }

    /**
     * Checks if the current tuple can fit in the current leaf page based on space requirements.
     * @param tuple The tuple to be added.
     * @return true if the tuple can fit, false otherwise.
     */
    private boolean canCurrentTupleFit(ITupleReference tuple) {
        int requiredSpace = columnWriter.getPageZeroWriterOccupiedSpace(maxColumnsInPageZerothSegment,
                columnarFrame.getBuffer().capacity(), true, pageZeroWriterType);
        requiredSpace += columnWriter.getPrimaryKeysEstimatedSize();
        requiredSpace += lowKey.getTuple().getTupleSize() + getSplitKeySize(tuple);
        requiredSpace += columnWriter.bytesRequired(tuple);
        lastRequiredFreeSpace = requiredSpace;

        // If the page has enough space, check if we have enough buffers.
        // If not, we need to flush to avoid deadlock on column buffers.
        return bufferCache.getPageSize() > requiredSpace;
    }

    /**
     * Handles setup for the very first tuple in the leaf page.
     * Reserves the required number of column buffers and sets the writer type.
     * @return false, as the first tuple always fits after setup.
     */
    private boolean handleFirstTuple() throws HyracksDataException {
        int requiredBuffers = columnWriter.getRequiredTemporaryBuffersCountIncludingCurrentTuple();
        int additionalBuffersNeeded = requiredBuffers - reservedBufferCount;
        if (additionalBuffersNeeded > 0) {
            reserveBuffers(additionalBuffersNeeded);
            reservedBufferCount += additionalBuffersNeeded;
        }
        columnWriter.setWriterType(pageZeroWriterType);
        return false;
    }

    /** Encodes the leaf's columns into its pages: part of the transformation, though it runs as the leaf fills. */
    private void flushColumns() throws HyracksDataException {
        long flushStart = System.nanoTime();
        columnarFrame.flush(columnWriter, tupleCount, maxColumnsInPageZerothSegment, lowKey.getTuple(),
                splitKey.getTuple(), this);
        transformNanos += System.nanoTime() - flushStart;
    }

    private void setMinMaxKeys(ITupleReference tuple) {
        //Set max key
        setSplitKey(splitKey, tuple);
        if (setLowKey) {
            setSplitKey(lowKey, tuple);
            setLowKey = false;
        }
    }

    @Override
    public int getMaxLeafTupleCountOfLastPage() {
        return Math.max(maxLeafTupleCount, tupleCount);
    }

    @Override
    public void end() throws HyracksDataException {
        try {
            ensureWritersInitialized();
            if (tupleCount > 0) {
                splitKey.getTuple().resetByTupleOffset(splitKey.getBuffer().array(), 0);
                try {
                    flushColumns();
                    updatePageLayoutStat();
                } catch (Exception e) {
                    logState(e);
                    throw e;
                }
            }
            columnWriter.close();
            //We are done, return any temporary confiscated pages
            for (ICachedPage page : tempConfiscatedPages) {
                bufferCache.returnPage(page, false);
            }

            // For logging
            int numberOfTempConfiscatedPages = tempConfiscatedPages.size();
            tempConfiscatedPages.clear();
            //Where Page0 and columns pages will be written
            super.end();

            log("Finished", numberOfTempConfiscatedPages);
        } finally {
            ColumnStorageStats.onTransform(operationType, transformNanos, transformedTuples);
            // Release all column buffers held by this bulkloader
            releaseBuffers();
        }
    }

    @Override
    protected void writeFullLeafPage() throws HyracksDataException {
        try {
            NodeFrontier leafFrontier = nodeFrontiers.get(0);
            splitKey.getTuple().resetByTupleOffset(splitKey.getBuffer().array(), 0);
            splitKey.setLeftPage(leafFrontier.pageId);
            if (tupleCount > 0) {
                //We need to flush columns to confiscate all columns pages first before calling propagateBulk
                try {
                    flushColumns();
                    updatePageLayoutStat();
                } catch (Exception e) {
                    logState(e);
                    throw e;
                }
            }

            propagateBulk(1, pagesToWrite);

            //Take a page for the next leaf
            leafFrontier.pageId = freePageManager.takePage(metaFrame);
            columnarFrame.setNextLeaf(leafFrontier.pageId);

            /*
             * Write columns' pages first to ensure they (columns' pages) are written before pageZero.
             * It ensures pageZero does not land in between columns' pages if compression is enabled
             */
            writeColumnAndSegmentPages();
            //Then write page0
            write(leafFrontier.page);

            //Write interior nodes after writing columns pages
            for (ICachedPage c : pagesToWrite) {
                write(c);
            }

            // For logging
            maxNumberOfPagesInALeafNode = Math.max(maxNumberOfPagesInALeafNode, numberOfPagesInCurrentLeafNode);
            maxTupleCount = Math.max(maxTupleCount, tupleCount);
            maxLeafTupleCount = Math.max(maxLeafTupleCount, tupleCount);
            // Starts with 1 for page0
            numberOfPagesInCurrentLeafNode = 1;
            numberOfLeafNodes++;

            // Clear for next page
            pagesToWrite.clear();
            splitKey.setRightPage(leafFrontier.pageId);
            setLowKey = true;
            tupleCount = 0;
        } finally {
            // Release all column buffers held by this bulkloader for this leaf
            releaseBuffers();
        }
    }

    @Override
    protected void writeLastLeaf(ICachedPage page) throws HyracksDataException {
        /*
         * Write columns' pages first to ensure they (columns' pages) are written before pageZero.
         * It ensures pageZero does not land in between columns' pages if compression is enabled
         */
        writeColumnAndSegmentPages();
        super.writeLastLeaf(page);
    }

    private void updatePageLayoutStat() {
        if (columnWriter.getWriterFlag() == IColumnPageZeroWriter.MULTI_PAGE_DEFAULT_WRITER_FLAG) {
            densePagesCount++;
        } else {
            sparseLeafsCount++;
        }
    }

    private void writeColumnAndSegmentPages() throws HyracksDataException {
        for (ICachedPage c : columnsPages) {
            write(c);
        }

        // For logging
        int numberOfPagesInPersistedColumn = columnsPages.size();
        maxNumberOfPagesForAColumn = Math.max(maxNumberOfPagesForAColumn, numberOfPagesInPersistedColumn);
        numberOfPagesInCurrentLeafNode += numberOfPagesInPersistedColumn;
        columnsPages.clear();

        // persist page zero segments from 1 to the last segment
        for (ICachedPage page : pageZeroSegments) {
            write(page);
        }

        int numberOfPageZeroSegments = pageZeroSegments.size();
        maxNumberOfPageZeroSegments = Math.max(maxNumberOfPageZeroSegments, numberOfPageZeroSegments);
        pageZeroSegments.clear();

        // Indicate to the columnWriteContext that all columns were persisted
        columnWriteContext.columnsPersisted();
    }

    private void writeColumnsPages() throws HyracksDataException {
        for (ICachedPage c : columnsPages) {
            write(c);
        }

        // For logging
        int numberOfPagesInPersistedColumn = columnsPages.size();
        maxNumberOfPagesForAColumn = Math.max(maxNumberOfPagesForAColumn, numberOfPagesInPersistedColumn);
        numberOfPagesInCurrentLeafNode += numberOfPagesInPersistedColumn;

        columnsPages.clear();
        // Indicate to the columnWriteContext that all columns were persisted
        columnWriteContext.columnsPersisted();
    }

    @Override
    public void abort() throws HyracksDataException {
        try {
            for (ICachedPage page : columnsPages) {
                bufferCache.returnPage(page, false);
            }

            for (ICachedPage page : pageZeroSegments) {
                bufferCache.returnPage(page, false);
            }

            for (ICachedPage page : tempConfiscatedPages) {
                bufferCache.returnPage(page, false);
            }
            super.abort();
            // Release the acquired column buffer back to the pool
            columnWriter.abort();

            // For logging
            log("Aborted", tempConfiscatedPages.size());
        } finally {

            // Release all column buffers held by this bulkloader
            releaseBuffers();
        }
    }

    private void setSplitKey(ISplitKey splitKey, ITupleReference tuple) {
        int splitKeySize = getSplitKeySize(tuple);
        splitKey.initData(splitKeySize);
        tupleWriter.writeTupleFields(tuple, 0, cmp.getKeyFieldCount(), splitKey.getBuffer().array(), 0);
        splitKey.getTuple().resetByTupleOffset(splitKey.getBuffer().array(), 0);
    }

    private int getSplitKeySize(ITupleReference tuple) {
        return tupleWriter.bytesRequired(tuple, 0, cmp.getKeyFieldCount());
    }

    private void log(String status, int numberOfTempConfiscatedPages) {
        if (!LOGGER.isDebugEnabled()) {
            return;
        }

        LOGGER.debug(
                "{} columnar bulkloader wrote maximum {} and last {} and used leafNodes: {}, tempPagesAllocated: {}, maxPagesPerColumn: {}, maxLeafNodePages: {}, denseLeafCount: {}, sparseLeafCount: {}, and maxPageZeroSegments: {}",
                status, maxTupleCount, tupleCount, numberOfLeafNodes, numberOfTempConfiscatedPages,
                maxNumberOfPagesForAColumn, maxNumberOfPagesInALeafNode, densePagesCount, sparseLeafsCount,
                maxNumberOfPageZeroSegments);
    }

    /*
     * ***********************************************************
     * IColumnWriteMultiPageOp
     * ***********************************************************
     */

    @Override
    public ByteBuffer confiscatePersistent() throws HyracksDataException {
        int pageId = freePageManager.takePage(metaFrame);
        long dpid = BufferedFileHandle.getDiskPageId(fileId, pageId);
        CachedPage page = (CachedPage) bufferCache.confiscatePage(dpid);
        columnsPages.add(page);
        return page.getBuffer();
    }

    @Override
    public ByteBuffer confiscatePageZeroPersistent() throws HyracksDataException {
        int pageId = freePageManager.takePage(metaFrame);
        long dpid = BufferedFileHandle.getDiskPageId(fileId, pageId);
        CachedPage page = (CachedPage) bufferCache.confiscatePage(dpid);
        pageZeroSegments.add(page);
        return page.getBuffer();
    }

    @Override
    public void persist() throws HyracksDataException {
        writeColumnsPages();
    }

    @Override
    public int getNumberOfPersistentBuffers() {
        return columnsPages.size();
    }

    @Override
    public ByteBuffer confiscateTemporary() throws HyracksDataException {
        CachedPage page = (CachedPage) bufferCache.confiscatePage(IBufferCache.INVALID_DPID);
        tempConfiscatedPages.add(page);
        return page.getBuffer();
    }

    @Override
    public ByteBuffer confiscateTemporary0thBuffer() {
        return columnBufferPool.getBuffer();
    }

    @Override
    public void releaseTemporary0thBuffer(ByteBuffer buffer) {
        columnBufferPool.recycle(buffer);
    }

    private void logState(Exception e) {
        try {
            ObjectNode state = JSONUtil.createObject();
            // number of tuples processed for the current leaf
            state.put("currentLeafTupleCount", tupleCount);
            // number of columns
            state.put("currentLeafColumnCount", columnWriter.getAbsoluteNumberOfColumns(false));
            // number of columns including current tuple
            state.put("currentColumnCount", columnWriter.getAbsoluteNumberOfColumns(true));
            state.put("lastRequiredFreeSpace", lastRequiredFreeSpace);
            state.put("splitKeyTupleSize", splitKey.getTuple().getTupleSize());
            state.put("splitKeyTupleSizeByTupleWriter", tupleWriter.bytesRequired(splitKey.getTuple()));
            state.put("lowKeyTupleSize", lowKey.getTuple().getTupleSize());
            ObjectNode bufNode = state.putObject("leafBufferDetails");
            columnarFrame.dumpBuffer(bufNode);
            LOGGER.error("pageZero flush failed {}", state, e);
        } catch (Exception ex) {
            e.addSuppressed(ex);
        }
    }

}
