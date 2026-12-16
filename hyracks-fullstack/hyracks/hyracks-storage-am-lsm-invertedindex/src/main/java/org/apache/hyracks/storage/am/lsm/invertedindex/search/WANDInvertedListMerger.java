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

import java.util.Arrays;
import java.util.List;

import org.apache.hyracks.api.dataflow.value.INormalizedKeyComputer;
import org.apache.hyracks.api.dataflow.value.ITypeTraits;
import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.util.ExceptionUtils;
import org.apache.hyracks.data.std.primitive.DoublePointable;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.dataflow.common.utils.NormalizedKeyUtils;
import org.apache.hyracks.dataflow.std.buffermanager.ISimpleFrameBufferManager;
import org.apache.hyracks.storage.am.common.tuples.TypeAwareTupleWriter;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInvertedIndex;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInvertedListTupleReference;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IWeightedInvertedListCursor;
import org.apache.hyracks.storage.am.lsm.invertedindex.util.InvertedIndexUtils;
import org.apache.hyracks.storage.common.MultiComparator;

public class WANDInvertedListMerger {

    private static final double THRESHOLD_RELATIVE_SLACK = 1e-9;
    // Relative to the sum of the magnitudes of the terms.
    private static final double SUM_ERROR_BOUND = 1e-12;

    private final MultiComparator invListCmp;
    private final ITypeTraits nullTypeTraits;
    private final ITypeTraits[] pkTypeTraits;
    private final boolean pksFixedLength;
    private final TypeAwareTupleWriter pkTupleWriter;
    // Null if the primary keys are of variable length.
    private final WANDTopKCandidates topKCandidates;
    private InvertedIndexFinalSearchResult finalSearchResult;

    private List<IWeightedInvertedListCursor> cursors;
    private double[] queryWeights;
    private double[] maxWeights;
    private double threshold;
    private double scoreMagnitude;
    private int tupleByteSize;
    private byte[] pivotPKBytes;
    private IInvertedListTupleReference pivotPKTuple;
    private int[] sortedIdx;
    // Cursors at the pivot, in query token order.
    private int[] pivotCursors;
    private boolean[] cursorExhausted;
    private boolean initialized = false;
    private boolean collectingTopK;
    private boolean pendingEmit;
    // Number of cursors at the front of sortedIdx that have moved and need to be re-sorted.
    private int movedPrefix;
    private WANDSearchPredicate.IDeletedKeyFilter deletedKeyFilter;
    private INormalizedKeyComputer keyNormalizer;
    private boolean keyDecisive;
    private int keyLength;
    private int[] keys = new int[0];
    private int[] pivotKey = new int[0];

    public WANDInvertedListMerger(IInvertedIndex invIndex, ISimpleFrameBufferManager bufferManager, int frameSize) {
        this.invListCmp = MultiComparator.create(invIndex.getInvListCmpFactories());
        this.nullTypeTraits = invIndex.getNullTypeTraits();
        this.pkTypeTraits = Arrays.copyOf(invIndex.getInvListTypeTraits(), invListCmp.getKeyFieldCount());
        this.pksFixedLength = InvertedIndexUtils.checkTypeTraitsAllFixed(pkTypeTraits);
        this.pkTupleWriter = pksFixedLength ? null
                : new TypeAwareTupleWriter(pkTypeTraits, nullTypeTraits, invIndex.getNullIntrospector());
        int pkLength = 0;
        for (ITypeTraits pkTypeTrait : pkTypeTraits) {
            pkLength += pksFixedLength ? pkTypeTrait.getFixedLength() : 0;
        }
        this.topKCandidates = pksFixedLength ? new WANDTopKCandidates(bufferManager, frameSize, pkLength) : null;
    }

    public double getThreshold() {
        return threshold;
    }

    public boolean merge(List<IWeightedInvertedListCursor> invListCursors, double[] queryWeights, double[] maxWeights,
            double threshold, int topK, WANDSearchPredicate.IDeletedKeyFilter deletedKeyFilter,
            INormalizedKeyComputer keyNormalizer, InvertedIndexFinalSearchResult finalSearchResult)
            throws HyracksDataException {
        this.cursors = invListCursors;
        this.deletedKeyFilter = deletedKeyFilter;
        this.keyNormalizer = keyNormalizer;
        this.queryWeights = queryWeights;
        this.maxWeights = maxWeights;
        this.threshold = threshold;
        this.finalSearchResult = finalSearchResult;
        this.pendingEmit = false;

        if (pivotPKTuple == null) {
            tupleByteSize = 0;
            if (pksFixedLength) {
                for (ITypeTraits t : pkTypeTraits) {
                    tupleByteSize += t.getFixedLength();
                }
            }
            int initialBufSize = Math.max(tupleByteSize, 64);
            pivotPKBytes = new byte[initialBufSize];
            pivotPKTuple = InvertedIndexUtils.createInvertedListTupleReference(pkTypeTraits, nullTypeTraits);
        }

        int numCursors = invListCursors.size();
        if (sortedIdx == null || numCursors > sortedIdx.length) {
            sortedIdx = new int[numCursors];
            pivotCursors = new int[numCursors];
            cursorExhausted = new boolean[numCursors];
        } else {
            Arrays.fill(cursorExhausted, 0, numCursors, false);
        }
        for (int i = 0; i < numCursors; i++) {
            sortedIdx[i] = i;
        }
        movedPrefix = numCursors;
        if (keyNormalizer != null) {
            keyLength = keyNormalizer.getNormalizedKeyProperties().getNormalizedKeyLength();
            keyDecisive = keyNormalizer.getNormalizedKeyProperties().isDecisive() && invListCmp.getKeyFieldCount() == 1;
            if (keys.length < numCursors * keyLength) {
                keys = new int[numCursors * keyLength];
            }
            if (pivotKey.length < keyLength) {
                pivotKey = new int[keyLength];
            }
        }

        for (int i = 0; i < numCursors; i++) {
            IWeightedInvertedListCursor cursor = invListCursors.get(i);
            cursor.prepareLoadPages();
            cursor.loadPages();
            advanceCursor(i);
        }
        // If the memory is not enough for the top k, the search returns all candidates.
        collectingTopK = topK > 0 && topKCandidates != null && topKCandidates.reserve(topK);

        initialized = true;

        finalSearchResult.resetBuffer();
        return mergeLoop();
    }

    public boolean continueMerge() throws HyracksDataException {
        if (!initialized) {
            throw HyracksDataException.create(ErrorCode.ILLEGAL_STATE, "WAND merge not initialized");
        }
        finalSearchResult.resetBuffer();
        return mergeLoop();
    }

    private boolean mergeLoop() throws HyracksDataException {
        if (pendingEmit) {
            if (!finalSearchResult.append(pivotPKTuple, 1)) {
                return false;
            }
            pendingEmit = false;
        }
        int numCursors = cursors.size();
        while (true) {
            restoreCursorOrder(numCursors);
            int pivotIdx = findPivot(numCursors);
            if (pivotIdx < 0) {
                return true;
            }
            int pivotCursorIdx = sortedIdx[pivotIdx];
            savePivotPK(pivotCursorIdx);
            if (allLeadingCursorsAtPivot(pivotCursorIdx)) {
                double score = scoreAtPivot(numCursors);
                if (reachesThreshold(score, scoreMagnitude)) {
                    if (collectingTopK) {
                        collectTopKCandidate(score);
                    } else if (!finalSearchResult.append(pivotPKTuple, 1)) {
                        pendingEmit = true;
                        advanceCursorsAtPivot(numCursors);
                        return false;
                    }
                }
                advanceCursorsAtPivot(numCursors);
            } else {
                skipCursorsToPivot(pivotIdx);
            }
        }
    }

    private int findPivot(int numCursors) {
        double scoreUpperBound = 0.0;
        double magnitude = 0.0;
        for (int i = 0; i < numCursors; i++) {
            int cursorIdx = sortedIdx[i];
            if (cursorExhausted[cursorIdx]) {
                break;
            }
            double term = queryWeights[cursorIdx] * maxWeights[cursorIdx];
            scoreUpperBound += term;
            magnitude += Math.abs(term);
            // A NaN bound, from terms that overflow to both infinities, must not skip a document.
            if (Double.isNaN(scoreUpperBound) || reachesThreshold(scoreUpperBound, magnitude)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Tolerates the rounding error of the score. The query computes the exact score of each candidate.
     *
     * @param magnitude the sum of the magnitudes of the terms of the score
     */
    private boolean reachesThreshold(double score, double magnitude) {
        if (score >= threshold) {
            return true;
        }
        if (!Double.isFinite(threshold)) {
            return false;
        }
        double slack = Math.abs(threshold) * THRESHOLD_RELATIVE_SLACK + magnitude * SUM_ERROR_BOUND;
        return score >= threshold - slack;
    }

    private boolean allLeadingCursorsAtPivot(int pivotCursorIdx) throws HyracksDataException {
        return compareCursorKeys(sortedIdx[0], pivotCursorIdx) == 0;
    }

    private void savePivotPK(int pivotCursorIdx) {
        ITupleReference tuple = cursors.get(pivotCursorIdx).getTuple();
        int size = getPKTupleSize(tuple);
        if (pivotPKBytes.length < size) {
            pivotPKBytes = new byte[size];
        }
        writePK(tuple, pivotPKBytes);
        pivotPKTuple.reset(pivotPKBytes, 0);
        if (keyNormalizer != null) {
            System.arraycopy(keys, pivotCursorIdx * keyLength, pivotKey, 0, keyLength);
        }
    }

    /**
     * Uses Neumaier summation in query token order, so that the score is the same as the one in the query.
     */
    private double scoreAtPivot(int numCursors) throws HyracksDataException {
        int numAtPivot = 0;
        while (numAtPivot < numCursors) {
            int cursorIdx = sortedIdx[numAtPivot];
            if (cursorExhausted[cursorIdx] || compareToPivot(cursorIdx) != 0) {
                break;
            }
            pivotCursors[numAtPivot++] = cursorIdx;
        }
        Arrays.sort(pivotCursors, 0, numAtPivot);
        double score = 0.0;
        double compensation = 0.0;
        double magnitude = 0.0;
        for (int i = 0; i < numAtPivot; i++) {
            int cursorIdx = pivotCursors[i];
            double term = queryWeights[cursorIdx] * readWeight(cursors.get(cursorIdx).getTuple());
            double sum = score + term;
            compensation += Math.abs(score) >= Math.abs(term) ? (score - sum) + term : (term - sum) + score;
            score = sum;
            magnitude += Math.abs(term);
        }
        scoreMagnitude = magnitude;
        // An infinite sum plus its compensation is NaN.
        return Double.isFinite(score) ? score + compensation : score;
    }

    private void collectTopKCandidate(double score) throws HyracksDataException {
        if (topKCandidates.isFull() && score <= topKCandidates.minScore()) {
            return;
        }
        if (deletedKeyFilter != null && deletedKeyFilter.isDeleted(pivotPKTuple)) {
            return;
        }
        topKCandidates.offer(score, pivotPKBytes);
        if (topKCandidates.isFull()) {
            threshold = topKCandidates.minScore();
        }
    }

    WANDTopKCandidates getTopKCandidates() {
        return collectingTopK ? topKCandidates : null;
    }

    void releaseTopKCandidates() {
        collectingTopK = false;
        if (topKCandidates != null) {
            topKCandidates.release();
        }
    }

    private void advanceCursorsAtPivot(int numCursors) throws HyracksDataException {
        int i = 0;
        for (; i < numCursors; i++) {
            int cursorIdx = sortedIdx[i];
            if (cursorExhausted[cursorIdx]) {
                break;
            }
            if (compareToPivot(cursorIdx) != 0) {
                break;
            }
            advanceCursor(cursorIdx);
        }
        movedPrefix = i;
    }

    private void skipCursorsToPivot(int pivotIdx) throws HyracksDataException {
        int i = 0;
        for (; i < pivotIdx; i++) {
            int cursorIdx = sortedIdx[i];
            if (cursorExhausted[cursorIdx]) {
                break;
            }
            if (compareToPivot(cursorIdx) >= 0) {
                break;
            }
            advanceCursorTo(cursorIdx);
        }
        movedPrefix = i;
    }

    private void advanceCursor(int cursorIdx) throws HyracksDataException {
        IWeightedInvertedListCursor cursor = cursors.get(cursorIdx);
        if (cursor.hasNext()) {
            cursor.next();
            normalizeKey(cursorIdx, cursor);
        } else {
            exhaustCursor(cursorIdx, cursor);
        }
    }

    private void advanceCursorTo(int cursorIdx) throws HyracksDataException {
        if (cursorExhausted[cursorIdx]) {
            return;
        }
        IWeightedInvertedListCursor cursor = cursors.get(cursorIdx);
        if (cursor.nextGEQ(pivotPKTuple, invListCmp)) {
            normalizeKey(cursorIdx, cursor);
        } else {
            exhaustCursor(cursorIdx, cursor);
        }
    }

    private void normalizeKey(int cursorIdx, IWeightedInvertedListCursor cursor) {
        if (keyNormalizer != null) {
            ITupleReference tuple = cursor.getTuple();
            keyNormalizer.normalize(tuple.getFieldData(0), tuple.getFieldStart(0), tuple.getFieldLength(0), keys,
                    cursorIdx * keyLength);
        }
    }

    private void exhaustCursor(int cursorIdx, IWeightedInvertedListCursor cursor) throws HyracksDataException {
        cursorExhausted[cursorIdx] = true;
        try {
            cursor.unloadPages();
        } finally {
            cursor.close();
        }
    }

    private void restoreCursorOrder(int n) throws HyracksDataException {
        for (int i = movedPrefix - 1; i >= 0; i--) {
            int key = sortedIdx[i];
            int lo = i + 1;
            int hi = n;
            while (lo < hi) {
                int mid = (lo + hi) >>> 1;
                if (compareCursorOrder(sortedIdx[mid], key) <= 0) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            System.arraycopy(sortedIdx, i + 1, sortedIdx, i, lo - i - 1);
            sortedIdx[lo - 1] = key;
        }
        movedPrefix = 0;
    }

    private int compareCursorOrder(int a, int b) throws HyracksDataException {
        if (cursorExhausted[a] && cursorExhausted[b]) {
            return 0;
        }
        if (cursorExhausted[a]) {
            return 1;
        }
        if (cursorExhausted[b]) {
            return -1;
        }
        return compareCursorKeys(a, b);
    }

    private int compareCursorKeys(int a, int b) throws HyracksDataException {
        if (keyNormalizer != null) {
            int cmp = NormalizedKeyUtils.compareNormalizeKeys(keys, a * keyLength, keys, b * keyLength, keyLength);
            if (cmp != 0 || keyDecisive) {
                return cmp;
            }
        }
        return invListCmp.compare(cursors.get(a).getTuple(), cursors.get(b).getTuple());
    }

    private int compareToPivot(int cursorIdx) throws HyracksDataException {
        if (keyNormalizer != null) {
            int cmp = NormalizedKeyUtils.compareNormalizeKeys(keys, cursorIdx * keyLength, pivotKey, 0, keyLength);
            if (cmp != 0 || keyDecisive) {
                return cmp;
            }
        }
        return invListCmp.compare(cursors.get(cursorIdx).getTuple(), pivotPKTuple);
    }

    private void writePK(ITupleReference tuple, byte[] target) {
        if (pksFixedLength) {
            int offset = 0;
            for (int i = 0; i < pkTypeTraits.length; i++) {
                int length = tuple.getFieldLength(i);
                System.arraycopy(tuple.getFieldData(i), tuple.getFieldStart(i), target, offset, length);
                offset += length;
            }
        } else {
            pkTupleWriter.writeTupleFields(tuple, 0, pkTypeTraits.length, target, 0);
        }
    }

    private int getPKTupleSize(ITupleReference tuple) {
        if (!pksFixedLength) {
            return pkTupleWriter.bytesRequired(tuple, 0, pkTypeTraits.length);
        }
        return tupleByteSize;
    }

    private double readWeight(ITupleReference tuple) {
        int lastField = tuple.getFieldCount() - 1;
        return DoublePointable.getDouble(tuple.getFieldData(lastField), tuple.getFieldStart(lastField));
    }

    public void close() throws HyracksDataException {
        if (cursors == null) {
            return;
        }
        Throwable failure = null;
        for (int i = 0; i < cursors.size(); i++) {
            if (!cursorExhausted[i]) {
                IWeightedInvertedListCursor cursor = cursors.get(i);
                try {
                    cursor.unloadPages();
                } catch (Throwable th) {
                    failure = ExceptionUtils.suppress(failure, th);
                }
                try {
                    cursor.close();
                } catch (Throwable th) {
                    failure = ExceptionUtils.suppress(failure, th);
                }
            }
        }
        cursors = null;
        initialized = false;
        if (failure != null) {
            throw HyracksDataException.create(failure);
        }
    }
}
