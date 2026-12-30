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
package org.apache.hyracks.storage.am.lsm.invertedindex.ondisk.fixedsize;

import java.nio.ByteBuffer;

import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.value.ITypeTraits;
import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.storage.am.common.api.INullIntrospector;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IWeightedInvertedListCursor;
import org.apache.hyracks.storage.common.IIndexCursorStats;
import org.apache.hyracks.storage.common.MultiComparator;
import org.apache.hyracks.storage.common.buffercache.IBufferCache;

public class WeightedFixedSizeOnDiskInvertedListCursor extends FixedSizeElementOnDiskInvertedListCursor
        implements IWeightedInvertedListCursor {

    private double maxWeight;

    public WeightedFixedSizeOnDiskInvertedListCursor(IBufferCache bufferCache, int fileId, ITypeTraits[] invListFields,
            IHyracksTaskContext ctx, IIndexCursorStats stats, ITypeTraits nullTypeTraits,
            INullIntrospector nullIntrospector) throws HyracksDataException {
        super(bufferCache, fileId, invListFields, ctx, stats, nullTypeTraits, nullIntrospector);
    }

    @Override
    public void setMaxWeight(double maxWeight) {
        this.maxWeight = maxWeight;
    }

    @Override
    public double getMaxWeight() {
        return maxWeight;
    }

    /**
     * Uses a single frame, since a WAND search keeps all cursors open at the same time.
     */
    @Override
    public void prepareLoadPages() throws HyracksDataException {
        clearBuffers();
        if (buffers.isEmpty()) {
            ByteBuffer frame = bufferManagerForSearch.acquireFrame(bufferCache.getPageSize());
            if (frame == null) {
                throw HyracksDataException.create(ErrorCode.NOT_ENOUGH_BUDGET_FOR_TEXTSEARCH, getClass().getName());
            }
            buffers.add(frame);
        }
    }

    @Override
    public boolean nextGEQ(ITupleReference target, MultiComparator cmp) throws HyracksDataException {
        while (cmp.compare(target, bufferEndElementTuple) > 0) {
            if (!moreBlocksToRead) {
                return false;
            }
            loadPages();
        }
        // The target is usually close, so gallop before the binary search.
        int lo = Math.max(bufferStartElementIx, currentElementIxForScan);
        int hi = bufferEndElementIx;
        for (int step = 1; lo < hi; step <<= 1) {
            int probe = Math.min(lo + step - 1, hi);
            getElementAtIndex(probe, tuple);
            if (cmp.compare(tuple, target) >= 0) {
                hi = probe;
                break;
            }
            lo = probe + 1;
        }
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            getElementAtIndex(mid, tuple);
            if (cmp.compare(tuple, target) < 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        getElementAtIndex(lo, tuple);
        int pageOff = bufferStartPageId == startPageId ? startOff : 0;
        currentPageIxForScan = 0;
        currentOffsetForScan = pageOff + (lo - bufferStartElementIx) * elementSize;
        currentElementIxForScan = lo + 1;
        return true;
    }
}
