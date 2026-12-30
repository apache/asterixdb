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

import java.util.concurrent.atomic.DoubleAccumulator;

import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.value.IBinaryComparatorFactory;
import org.apache.hyracks.api.dataflow.value.ITypeTraits;
import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.util.HyracksConstants;
import org.apache.hyracks.data.std.primitive.DoublePointable;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.storage.am.btree.impls.BTree.BTreeAccessor;
import org.apache.hyracks.storage.am.common.api.IIndexOperationContext;
import org.apache.hyracks.storage.am.common.api.INullIntrospector;
import org.apache.hyracks.storage.am.common.api.IPageManager;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInvertedListCursor;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IWeightedInvertedListCursor;
import org.apache.hyracks.storage.am.lsm.invertedindex.fulltext.IFullTextConfigEvaluatorFactory;
import org.apache.hyracks.storage.am.lsm.invertedindex.tokenizers.IBinaryTokenizerFactory;
import org.apache.hyracks.storage.common.IIndexAccessParameters;
import org.apache.hyracks.storage.common.buffercache.IBufferCache;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class WeightedInMemoryInvertedIndex extends InMemoryInvertedIndex {

    private static final Logger LOGGER = LogManager.getLogger();

    // A single maximum for all lists, so that its size does not depend on the number of dimensions.
    private final DoubleAccumulator maxWeight = new DoubleAccumulator(Math::max, 0.0);

    public WeightedInMemoryInvertedIndex(IBufferCache virtualBufferCache, IPageManager virtualFreePageManager,
            ITypeTraits[] invListTypeTraits, IBinaryComparatorFactory[] invListCmpFactories,
            ITypeTraits[] tokenTypeTraits, IBinaryComparatorFactory[] tokenCmpFactories,
            IBinaryTokenizerFactory tokenizerFactory, IFullTextConfigEvaluatorFactory fullTextConfigEvaluatorFactory,
            FileReference btreeFileRef, ITypeTraits nullTypeTraits, INullIntrospector nullIntrospector)
            throws HyracksDataException {
        super(virtualBufferCache, virtualFreePageManager, invListTypeTraits, invListCmpFactories, tokenTypeTraits,
                tokenCmpFactories, tokenizerFactory, fullTextConfigEvaluatorFactory, btreeFileRef, nullTypeTraits,
                nullIntrospector);
    }

    @Override
    public void clear() throws HyracksDataException {
        super.clear();
        maxWeight.reset();
    }

    @Override
    public void destroy() throws HyracksDataException {
        super.destroy();
        maxWeight.reset();
    }

    @Override
    protected void onAfterInsertTuple(ITupleReference tuple) {
        int weightField = tuple.getFieldCount() - 1;
        maxWeight.accumulate(
                DoublePointable.getDouble(tuple.getFieldData(weightField), tuple.getFieldStart(weightField)));
    }

    /**
     * Skips a vector that the tokenizer rejects, so that its insert can be rolled back. It does not have any postings.
     */
    @Override
    public void delete(ITupleReference tuple, BTreeAccessor btreeAccessor, IIndexOperationContext ictx)
            throws HyracksDataException {
        InMemoryInvertedIndexOpContext ctx = (InMemoryInvertedIndexOpContext) ictx;
        try {
            ctx.getTupleIter().reset(tuple);
        } catch (HyracksDataException e) {
            if (ErrorCode.HYRACKS.equals(e.getComponent())) {
                throw e;
            }
            LOGGER.debug("Skipped deleting a sparse vector that cannot be tokenized", e);
            return;
        }
        while (ctx.getTupleIter().hasNext()) {
            ctx.getTupleIter().next();
            try {
                btreeAccessor.delete(ctx.getTupleIter().getTuple());
            } catch (HyracksDataException e) {
                if (!e.matches(ErrorCode.UPDATE_OR_DELETE_NON_EXISTENT_KEY)) {
                    throw e;
                }
            }
        }
    }

    @Override
    public void openInvertedListCursor(IInvertedListCursor listCursor, ITupleReference searchKey,
            IIndexOperationContext ictx) throws HyracksDataException {
        super.openInvertedListCursor(listCursor, searchKey, ictx);
        ((IWeightedInvertedListCursor) listCursor).setMaxWeight(maxWeight.get());
    }

    @Override
    public IInvertedListCursor createInvertedListCursor(IHyracksTaskContext ctx) {
        return new WeightedInMemoryInvertedListCursor(invListTypeTraits.length, tokenTypeTraits.length);
    }

    @Override
    public InMemoryInvertedIndexAccessor createAccessor(IIndexAccessParameters iap) throws HyracksDataException {
        return new WeightedInMemoryInvertedIndexAccessor(this,
                new InMemoryInvertedIndexOpContext(btree, tokenCmpFactories, tokenizerFactory,
                        fullTextConfigEvaluatorFactory),
                (IHyracksTaskContext) iap.getParameters().get(HyracksConstants.HYRACKS_TASK_CONTEXT));
    }

}
