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
package org.apache.asterix.dataflow.data.common;

import org.apache.hyracks.api.exceptions.HyracksDataException;

import it.unimi.dsi.fastutil.Arrays;
import it.unimi.dsi.fastutil.Swapper;
import it.unimi.dsi.fastutil.ints.IntComparator;

/**
 * A sparse vector with sorted, distinct dimensions. The values of a repeated dimension are summed.
 */
public final class SortedSparseVector {

    private long[] dims = new long[16];
    private double[] weights = new double[16];
    private final IntComparator byDim = (a, b) -> Long.compare(dims[a], dims[b]);
    private final Swapper swapEntries = this::swapEntries;
    private int size;

    /** @return false if a weight is not finite */
    public boolean reset(SparseVectorAccessor vector) throws HyracksDataException {
        int count = vector.size();
        if (dims.length < count) {
            dims = new long[count];
            weights = new double[count];
        }
        boolean strictlyIncreasing = true;
        boolean finite = true;
        for (int i = 0; i < count; i++) {
            dims[i] = vector.getIndex(i);
            weights[i] = vector.getValue(i);
            strictlyIncreasing &= i == 0 || dims[i] > dims[i - 1];
            finite &= Double.isFinite(weights[i]);
        }
        size = strictlyIncreasing ? count : sortAndMergeDuplicates(count);
        for (int i = 0; finite && i < size; i++) {
            finite = Double.isFinite(weights[i]);
        }
        return finite;
    }

    public int size() {
        return size;
    }

    public long getDimension(int i) {
        return dims[i];
    }

    public double getWeight(int i) {
        return weights[i];
    }

    private int sortAndMergeDuplicates(int count) {
        Arrays.mergeSort(0, count, byDim, swapEntries);
        int merged = 0;
        int i = 0;
        while (i < count) {
            long dim = dims[i];
            // Neumaier summation: compensation collects the rounding errors.
            double sum = 0.0;
            double compensation = 0.0;
            for (; i < count && dims[i] == dim; i++) {
                double value = weights[i];
                double next = sum + value;
                compensation += Math.abs(sum) >= Math.abs(value) ? (sum - next) + value : (value - next) + sum;
                sum = next;
            }
            dims[merged] = dim;
            // An infinite sum plus its compensation is NaN.
            weights[merged] = Double.isFinite(sum) ? sum + compensation : sum;
            merged++;
        }
        return merged;
    }

    private void swapEntries(int a, int b) {
        long dim = dims[a];
        dims[a] = dims[b];
        dims[b] = dim;
        double weight = weights[a];
        weights[a] = weights[b];
        weights[b] = weight;
    }
}
