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
package org.apache.hyracks.storage.am.lsm.invertedindex.inmemory;

import java.util.Arrays;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IWeightedInvertedListCursor;
import org.apache.hyracks.storage.common.MultiComparator;

public class WeightedInMemoryInvertedListCursor extends InMemoryInvertedListCursor
        implements IWeightedInvertedListCursor {

    private MultiComparator btreePrefixCmp;
    private double maxWeight = 0.0;

    public WeightedInMemoryInvertedListCursor(int invListFieldCount, int tokenFieldCount) {
        super(invListFieldCount, tokenFieldCount);
    }

    @Override
    public boolean nextGEQ(ITupleReference target, MultiComparator cmp) throws HyracksDataException {
        unloadPages();
        btreeSearchTuple.addTuple(target);
        btreePred.setLowKeyComparator(getBTreePrefixCmp(target.getFieldCount()));
        btreePred.setHighKeyComparator(tokenFieldsCmp);
        btreePred.setLowKey(btreeSearchTuple, true);
        btreePred.setHighKey(tokenTuple, true);
        try {
            btreeAccessor.search(btreeCursor, btreePred);
            cursorNeedsClose = true;
        } catch (Exception e) {
            btreeSearchTuple.removeLastTuple();
            throw HyracksDataException.create(e);
        }
        btreeSearchTuple.removeLastTuple();
        if (btreeCursor.hasNext()) {
            btreeCursor.next();
            return true;
        }
        unloadPages();
        return false;
    }

    private MultiComparator getBTreePrefixCmp(int targetFieldCount) {
        if (btreePrefixCmp == null) {
            int fieldCount = tokenFieldsCmp.getKeyFieldCount() + targetFieldCount;
            btreePrefixCmp = new MultiComparator(Arrays.copyOf(btreeCmp.getComparators(), fieldCount));
        }
        return btreePrefixCmp;
    }

    @Override
    public void setMaxWeight(double maxWeight) {
        this.maxWeight = maxWeight;
    }

    @Override
    public double getMaxWeight() {
        return maxWeight;
    }
}
