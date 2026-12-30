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
package org.apache.asterix.runtime.evaluators.functions.sparsevector;

import java.util.Arrays;

import org.apache.asterix.dataflow.data.common.SortedSparseVector;
import org.apache.asterix.dataflow.data.common.SparseVectorAccessor;
import org.apache.asterix.dataflow.data.common.SparseVectorAccessor.Status;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.evaluators.functions.PointableHelper;
import org.apache.asterix.runtime.exceptions.InvalidDataFormatException;
import org.apache.asterix.runtime.exceptions.TypeMismatchException;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;

import it.unimi.dsi.fastutil.longs.Long2DoubleOpenHashMap;

/**
 * Computes the dot product of two sparse vectors. The terms are summed in increasing dimension order, like in a WAND
 * search, so that both compute the same score. The second vector is cached, since it is usually a constant.
 */
public final class SparseVectorDotProduct {

    private final FunctionIdentifier funcId;
    private final SourceLocation sourceLoc;

    private final SparseVectorAccessor query;
    private final SparseVectorAccessor doc;

    private final SortedSparseVector sorted = new SortedSparseVector();
    private final Long2DoubleOpenHashMap queryWeights = new Long2DoubleOpenHashMap();
    private final ArrayBackedValueStorage cachedQuery = new ArrayBackedValueStorage();
    private boolean cachedQueryValid = false;

    private double value;

    /**
     * @param docType the type of the first argument, fully open if it is not declared
     * @param queryType the type of the second argument, fully open if it is not declared
     */
    public SparseVectorDotProduct(ARecordType docType, ARecordType queryType, FunctionIdentifier funcId,
            SourceLocation sourceLoc) {
        this.doc = new SparseVectorAccessor(docType);
        this.query = new SparseVectorAccessor(queryType);
        this.funcId = funcId;
        this.sourceLoc = sourceLoc;
        queryWeights.defaultReturnValue(0.0);
    }

    /**
     * @return false if a vector has missing or null fields, in which case {@code result} is set to missing or null
     */
    public boolean compute(IPointable docArg, IPointable queryArg, IPointable result) throws HyracksDataException {
        checkRecordTypeTag(docArg, 0);
        checkRecordTypeTag(queryArg, 1);
        Status docStatus = doc.reset(docArg.getByteArray(), docArg.getStartOffset(), docArg.getLength());
        boolean queryCached = isCachedQuery(queryArg);
        Status queryStatus = queryCached ? Status.VALID
                : query.reset(queryArg.getByteArray(), queryArg.getStartOffset(), queryArg.getLength());
        if (docStatus == Status.MISSING || queryStatus == Status.MISSING) {
            PointableHelper.setMissing(result);
            return false;
        }
        if (docStatus == Status.NULL || queryStatus == Status.NULL) {
            PointableHelper.setNull(result);
            return false;
        }
        checkValid(docStatus, doc, 0);
        checkValid(queryStatus, query, 1);
        if (!queryCached) {
            loadQueryWeights(queryArg);
        }
        sort(doc);
        // Neumaier summation: compensation collects the rounding errors.
        double sum = 0.0;
        double compensation = 0.0;
        for (int i = 0, n = sorted.size(); i < n; i++) {
            double term = sorted.getWeight(i) * queryWeights.get(sorted.getDimension(i));
            double next = sum + term;
            compensation += Math.abs(sum) >= Math.abs(term) ? (sum - next) + term : (term - next) + sum;
            sum = next;
        }
        // An infinite sum plus its compensation is NaN.
        value = Double.isFinite(sum) ? sum + compensation : sum;
        return true;
    }

    public double getValue() {
        return value;
    }

    private boolean isCachedQuery(IPointable ptr) {
        int len = ptr.getLength();
        return cachedQueryValid && len == cachedQuery.getLength()
                && Arrays.equals(ptr.getByteArray(), ptr.getStartOffset(), ptr.getStartOffset() + len,
                        cachedQuery.getByteArray(), cachedQuery.getStartOffset(), cachedQuery.getStartOffset() + len);
    }

    private void loadQueryWeights(IPointable ptr) throws HyracksDataException {
        cachedQueryValid = false;
        sort(query);
        queryWeights.clear();
        for (int i = 0, n = sorted.size(); i < n; i++) {
            queryWeights.put(sorted.getDimension(i), sorted.getWeight(i));
        }
        cachedQuery.set(ptr.getByteArray(), ptr.getStartOffset(), ptr.getLength());
        cachedQueryValid = true;
    }

    private void sort(SparseVectorAccessor vector) throws HyracksDataException {
        if (!sorted.reset(vector)) {
            throw new InvalidDataFormatException(sourceLoc, funcId, "sparse vector: values must be finite numbers");
        }
    }

    private void checkRecordTypeTag(IPointable ptr, int argOrdinal) throws HyracksDataException {
        byte tag = ptr.getByteArray()[ptr.getStartOffset()];
        if (tag != ATypeTag.SERIALIZED_RECORD_TYPE_TAG) {
            throw new TypeMismatchException(sourceLoc, funcId, argOrdinal, tag, ATypeTag.SERIALIZED_RECORD_TYPE_TAG);
        }
    }

    private void checkValid(Status status, SparseVectorAccessor vector, int argOrdinal) throws HyracksDataException {
        if (status == Status.NOT_A_LIST) {
            throw new TypeMismatchException(sourceLoc, funcId, argOrdinal, vector.getMismatchTag(),
                    ATypeTag.SERIALIZED_ORDEREDLIST_TYPE_TAG);
        }
        if (status == Status.LENGTH_MISMATCH) {
            throw new InvalidDataFormatException(sourceLoc, funcId,
                    "sparse vector: indices and values arrays must have equal length");
        }
    }
}
