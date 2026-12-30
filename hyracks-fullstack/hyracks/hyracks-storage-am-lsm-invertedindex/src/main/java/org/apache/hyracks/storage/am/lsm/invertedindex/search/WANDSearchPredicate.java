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

import java.io.Serial;

import org.apache.hyracks.api.dataflow.value.INormalizedKeyComputer;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.storage.am.lsm.invertedindex.fulltext.IFullTextConfigEvaluator;
import org.apache.hyracks.storage.am.lsm.invertedindex.tokenizers.IBinaryTokenizer;

public class WANDSearchPredicate extends InvertedIndexSearchPredicate {

    @Serial
    private static final long serialVersionUID = 1L;

    @FunctionalInterface
    public interface IDeletedKeyFilter {
        boolean isDeleted(ITupleReference key) throws HyracksDataException;
    }

    private transient IDeletedKeyFilter deletedKeyFilter;
    private transient INormalizedKeyComputer keyNormalizer;

    public WANDSearchPredicate(IBinaryTokenizer queryTokenizer, IFullTextConfigEvaluator fullTextConfigEvaluator,
            WANDSearchModifier searchModifier, ITupleReference minFilterTuple, ITupleReference maxFilterTuple,
            boolean isFullTextSearchQuery) {
        super(queryTokenizer, fullTextConfigEvaluator, searchModifier, minFilterTuple, maxFilterTuple,
                isFullTextSearchQuery);
    }

    /**
     * Also resets the threshold that the top k of the previous query has raised.
     */
    @Override
    public void setQueryTuple(ITupleReference queryTuple) {
        super.setQueryTuple(queryTuple);
        ((WANDSearchModifier) getSearchModifier()).resetScoreThreshold();
    }

    public void setDeletedKeyFilter(IDeletedKeyFilter deletedKeyFilter) {
        this.deletedKeyFilter = deletedKeyFilter;
    }

    public IDeletedKeyFilter getDeletedKeyFilter() {
        return deletedKeyFilter;
    }

    public void setKeyNormalizer(INormalizedKeyComputer keyNormalizer) {
        this.keyNormalizer = keyNormalizer;
    }

    public INormalizedKeyComputer getKeyNormalizer() {
        return keyNormalizer;
    }

    public double getScoreThreshold() {
        return ((WANDSearchModifier) getSearchModifier()).getScoreThreshold();
    }

    public void updateScoreThreshold(double threshold) {
        ((WANDSearchModifier) getSearchModifier()).updateScoreThreshold(threshold);
    }

    public int getTopK() {
        return ((WANDSearchModifier) getSearchModifier()).getTopK();
    }
}
