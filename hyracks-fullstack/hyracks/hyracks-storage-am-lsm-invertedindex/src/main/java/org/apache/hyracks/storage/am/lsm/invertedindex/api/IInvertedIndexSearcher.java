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
import org.apache.hyracks.api.job.profiling.IOperatorStats;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.storage.am.common.api.IIndexOperationContext;
import org.apache.hyracks.storage.am.lsm.invertedindex.search.InvertedIndexSearchPredicate;
import org.apache.hyracks.storage.common.IIndexCursor;

/**
 * Inverted index search cursor class that conducts the actual inverted index traversal
 *
 */
public interface IInvertedIndexSearcher {
    /**
     * Searches the given inverted index using the search predicate and initializes the result cursor.
     */
    public void search(IIndexCursor resultCursor, InvertedIndexSearchPredicate searchPred, IIndexOperationContext ictx)
            throws HyracksDataException;

    /**
     * Continues the search process if it is paused. (e.g., output buffer full)
     *
     * @return true only if all search process is done.
     *         false otherwise.
     */
    public boolean continueSearch() throws HyracksDataException;

    public boolean hasNext() throws HyracksDataException;

    public void next() throws HyracksDataException;

    public void destroy() throws HyracksDataException;

    public ITupleReference getTuple();

    default void setStats(IOperatorStats stats) {
    }
}
