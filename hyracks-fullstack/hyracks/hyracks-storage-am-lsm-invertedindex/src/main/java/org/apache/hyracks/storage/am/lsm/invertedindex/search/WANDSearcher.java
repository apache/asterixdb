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

package org.apache.hyracks.storage.am.lsm.invertedindex.search;

import java.util.ArrayList;
import java.util.Arrays;

import org.apache.hyracks.api.comm.IFrameTupleAccessor;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.value.ITypeTraits;
import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.dataflow.std.buffermanager.ISimpleFrameBufferManager;
import org.apache.hyracks.storage.am.common.api.IIndexOperationContext;
import org.apache.hyracks.storage.am.common.api.INullIntrospector;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInPlaceInvertedIndex;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInvertedListCursor;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInvertedListTupleReference;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IWeightedInvertedListCursor;
import org.apache.hyracks.storage.am.lsm.invertedindex.tokenizers.IToken;
import org.apache.hyracks.storage.am.lsm.invertedindex.tokenizers.IWeightedToken;
import org.apache.hyracks.storage.am.lsm.invertedindex.util.InvertedIndexUtils;
import org.apache.hyracks.storage.common.IIndexCursor;

public class WANDSearcher extends AbstractInvertedIndexSearcher {

    protected final ArrayList<IWeightedInvertedListCursor> invListCursors = new ArrayList<>();
    private WANDSearchPredicate activeWandPred;
    private WANDTopKCandidates topKCandidates;
    private int topKIndex;
    private double[] queryWeights = new double[32];
    private double[] maxWeights = new double[32];
    private final WANDInvertedListMerger merger;

    public WANDSearcher(IInPlaceInvertedIndex invIndex, IHyracksTaskContext ctx) throws HyracksDataException {
        super(invIndex, ctx);
        merger = new WANDInvertedListMerger(invIndex, bufferManager, ctx.getInitialFrameSize());
    }

    @Override
    protected InvertedIndexFinalSearchResult createFinalSearchResult(ITypeTraits[] invListTypeTraits,
            IHyracksTaskContext ctx, ISimpleFrameBufferManager bufferManager, ITypeTraits nullTypeTraits,
            INullIntrospector nullIntrospector) throws HyracksDataException {
        return new WANDSearchResult(invListTypeTraits, ctx, bufferManager, nullTypeTraits, nullIntrospector);
    }

    @Override
    protected IInvertedListTupleReference createSearchResultTuple(ITypeTraits[] invListTypeTraits,
            ITypeTraits nullTypeTraits) throws HyracksDataException {
        return InvertedIndexUtils.createInvertedListTupleReference(
                InvertedIndexUtils.stripWeightField(invListTypeTraits), nullTypeTraits);
    }

    @Override
    protected IFrameTupleAccessor createSearchResultAccessor(int frameSize, ITypeTraits[] invListTypeTraits,
            ITypeTraits nullTypeTraits, INullIntrospector nullIntrospector) throws HyracksDataException {
        return InvertedIndexUtils.createInvertedListFrameTupleAccessor(frameSize,
                InvertedIndexUtils.stripWeightField(invListTypeTraits), nullTypeTraits, nullIntrospector);
    }

    @Override
    protected void onQueryToken(IToken token, int index) throws HyracksDataException {
        if (!(token instanceof IWeightedToken weightedToken)) {
            throw HyracksDataException.create(ErrorCode.INVALID_INPUT_PARAMETER,
                    "WAND queries require weighted tokens");
        }
        double weight = weightedToken.getWeight();
        if (weight < 0 || !Double.isFinite(weight)) {
            throw HyracksDataException.create(ErrorCode.INVALID_INPUT_PARAMETER,
                    "WAND query weights must be non-negative finite numbers");
        }
        if (index >= queryWeights.length) {
            queryWeights = Arrays.copyOf(queryWeights, Math.max(queryWeights.length * 2, index + 1));
        }
        queryWeights[index] = weight;
    }

    @Override
    public void search(IIndexCursor resultCursor, InvertedIndexSearchPredicate searchPred, IIndexOperationContext ictx)
            throws HyracksDataException {
        if (!(searchPred instanceof WANDSearchPredicate wandPred)) {
            throw HyracksDataException.create(ErrorCode.INVALID_INPUT_PARAMETER);
        }
        activeWandPred = wandPred;

        prepareSearch();
        tokenizeQuery(searchPred);
        int numQueryTokens = queryTokenAppender.getTupleCount();

        invListCursors.clear();
        invListCursorCache.reset();
        if (maxWeights.length < numQueryTokens) {
            maxWeights = new double[numQueryTokens];
        }
        try {
            for (int i = 0; i < numQueryTokens; i++) {
                searchKey.reset(queryTokenAppender, i);
                IWeightedInvertedListCursor invListCursor = (IWeightedInvertedListCursor) invListCursorFactory.create();
                invListCursors.add(invListCursor);
                invIndex.openInvertedListCursor(invListCursor, searchKey, ictx);
                maxWeights[i] = invListCursor.getMaxWeight();
            }
        } catch (Throwable th) {
            for (IInvertedListCursor cursor : invListCursors) {
                unloadAndClose(cursor, th);
            }
            throw HyracksDataException.create(th);
        }

        topKCandidates = null;
        try {
            finalSearchResult.reset();
            isFinishedSearch = merger.merge(invListCursors, queryWeights, maxWeights,
                    wandPred.getScoreThreshold(), wandPred.getTopK(), wandPred.getDeletedKeyFilter(),
                    wandPred.getKeyNormalizer(), finalSearchResult);
            topKCandidates = merger.getTopKCandidates();
            if (topKCandidates != null) {
                topKIndex = 0;
                double newThreshold = merger.getThreshold();
                merger.close();
                wandPred.updateScoreThreshold(newThreshold);
                isFinishedSearch = true;
            } else {
                searchResultBuffer = finalSearchResult.getNextFrame();
                searchResultTupleIndex = 0;
                searchResultFta.reset(searchResultBuffer);
                if (isFinishedSearch) {
                    double newThreshold = merger.getThreshold();
                    merger.close();
                    finalSearchResult.finalizeWrite();
                    wandPred.updateScoreThreshold(newThreshold);
                }
            }
        } catch (Throwable th) {
            try {
                merger.close();
            } catch (Throwable closeFailure) {
                th.addSuppressed(closeFailure);
            }
            throw HyracksDataException.create(th);
        }
        resultCursor.open(null, searchPred);
    }

    private static void unloadAndClose(IInvertedListCursor cursor, Throwable root) {
        try {
            cursor.unloadPages();
        } catch (Throwable th) {
            root.addSuppressed(th);
        }
        try {
            cursor.close();
        } catch (Throwable th) {
            root.addSuppressed(th);
        }
    }

    @Override
    public void destroy() throws HyracksDataException {
        try {
            super.destroy();
        } finally {
            merger.releaseTopKCandidates();
            merger.close();
        }
    }

    @Override
    public boolean hasNext() throws HyracksDataException {
        if (topKCandidates != null) {
            if (topKIndex < topKCandidates.size()) {
                return true;
            }
            topKCandidates = null;
            merger.releaseTopKCandidates();
            return false;
        }
        return super.hasNext();
    }

    @Override
    public void next() throws HyracksDataException {
        if (topKCandidates != null) {
            searchResultTuple.reset(topKCandidates.getBytes(), topKCandidates.getPKOffset(topKIndex++));
            return;
        }
        super.next();
    }

    @Override
    public ITupleReference getTuple() {
        if (topKCandidates != null) {
            return searchResultTuple;
        }
        return super.getTuple();
    }

    @Override
    public boolean continueSearch() throws HyracksDataException {
        if (topKCandidates != null || isFinishedSearch) {
            return true;
        }
        isFinishedSearch = merger.continueMerge();
        searchResultBuffer = finalSearchResult.getNextFrame();
        searchResultTupleIndex = 0;
        searchResultFta.reset(searchResultBuffer);
        if (isFinishedSearch) {
            double newThreshold = merger.getThreshold();
            merger.close();
            finalSearchResult.finalizeWrite();
            activeWandPred.updateScoreThreshold(newThreshold);
        }
        return isFinishedSearch;
    }
}
