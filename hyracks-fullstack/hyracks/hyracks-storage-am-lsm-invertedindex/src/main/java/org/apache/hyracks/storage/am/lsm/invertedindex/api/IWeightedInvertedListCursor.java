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
package org.apache.hyracks.storage.am.lsm.invertedindex.api;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.storage.common.MultiComparator;

/**
 * A cursor over an inverted list whose elements have a weight after the primary key.
 */
public interface IWeightedInvertedListCursor extends IInvertedListCursor {

    void setMaxWeight(double maxWeight);

    double getMaxWeight();

    /**
     * Moves the cursor forward to the first element that is greater than or equal to the target.
     * The target must be greater than the current element.
     *
     * @return false if there is no such element
     */
    boolean nextGEQ(ITupleReference target, MultiComparator cmp) throws HyracksDataException;
}
