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
package org.apache.hyracks.storage.am.lsm.invertedindex.ondisk;

import java.io.DataOutput;
import java.io.IOException;

import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.value.IBinaryComparatorFactory;
import org.apache.hyracks.api.dataflow.value.ITypeTraits;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.data.std.primitive.DoublePointable;
import org.apache.hyracks.data.std.primitive.IntegerPointable;
import org.apache.hyracks.dataflow.common.comm.io.ArrayTupleBuilder;
import org.apache.hyracks.dataflow.common.comm.io.ArrayTupleReference;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.storage.am.common.api.INullIntrospector;
import org.apache.hyracks.storage.am.common.api.IPageManagerFactory;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInvertedIndexSearcher;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInvertedListBuilder;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInvertedListCursor;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IWeightedInvertedListCursor;
import org.apache.hyracks.storage.am.lsm.invertedindex.ondisk.fixedsize.WeightedFixedSizeOnDiskInvertedListCursor;
import org.apache.hyracks.storage.am.lsm.invertedindex.ondisk.variablesize.WeightedVariableSizeOnDiskInvertedListCursor;
import org.apache.hyracks.storage.am.lsm.invertedindex.search.WANDSearcher;
import org.apache.hyracks.storage.am.lsm.invertedindex.tuples.TokenKeyPairTuple;
import org.apache.hyracks.storage.am.lsm.invertedindex.util.InvertedIndexUtils;
import org.apache.hyracks.storage.common.IIndexAccessParameters;
import org.apache.hyracks.storage.common.IIndexBulkLoader;
import org.apache.hyracks.storage.common.ISketchSampler;
import org.apache.hyracks.storage.common.NoOpIndexCursorStats;
import org.apache.hyracks.storage.common.buffercache.IBufferCache;
import org.apache.hyracks.storage.common.buffercache.IPageWriteCallback;

public class WeightedOnDiskInvertedIndex extends OnDiskInvertedIndex {

    protected final int invListMaxWeightField;

    public WeightedOnDiskInvertedIndex(IBufferCache bufferCache, IInvertedListBuilder invListBuilder,
            ITypeTraits[] invListTypeTraits, IBinaryComparatorFactory[] invListCmpFactories,
            ITypeTraits[] tokenTypeTraits, IBinaryComparatorFactory[] tokenCmpFactories, FileReference btreeFile,
            FileReference invListsFile, IPageManagerFactory pageManagerFactory, ITypeTraits nullTypeTraits,
            INullIntrospector nullIntrospector) throws HyracksDataException {
        super(bufferCache, invListBuilder, invListTypeTraits, invListCmpFactories, tokenTypeTraits, tokenCmpFactories,
                btreeFile, invListsFile, pageManagerFactory, nullTypeTraits, nullIntrospector);
        this.invListMaxWeightField = numTokenFields + 4;
    }

    @Override
    protected ITypeTraits[] getBTreeTypeTraits(ITypeTraits[] tokenTypeTraits) {
        ITypeTraits[] traits = new ITypeTraits[tokenTypeTraits.length + 5];
        System.arraycopy(tokenTypeTraits, 0, traits, 0, tokenTypeTraits.length);
        traits[tokenTypeTraits.length] = IntegerPointable.TYPE_TRAITS; // startPageId
        traits[tokenTypeTraits.length + 1] = IntegerPointable.TYPE_TRAITS; // endPageId
        traits[tokenTypeTraits.length + 2] = IntegerPointable.TYPE_TRAITS; // startOff
        traits[tokenTypeTraits.length + 3] = IntegerPointable.TYPE_TRAITS; // numElements
        traits[tokenTypeTraits.length + 4] = DoublePointable.TYPE_TRAITS; // maxWeight
        return traits;
    }

    @Override
    public IInvertedListCursor createInvertedListCursor(IHyracksTaskContext ctx) throws HyracksDataException {
        if (InvertedIndexUtils.checkTypeTraitsAllFixed(invListTypeTraits)) {
            return new WeightedFixedSizeOnDiskInvertedListCursor(bufferCache, fileId, invListTypeTraits, ctx,
                    NoOpIndexCursorStats.INSTANCE, nullTypeTraits, nullIntrospector);
        }
        return new WeightedVariableSizeOnDiskInvertedListCursor(bufferCache, fileId, invListTypeTraits, ctx,
                NoOpIndexCursorStats.INSTANCE, nullTypeTraits, nullIntrospector);
    }

    @Override
    public void openInvertedListCursor(ITupleReference btreeTuple, IInvertedListCursor listCursor,
            OnDiskInvertedIndexOpContext opCtx) throws HyracksDataException {
        super.openInvertedListCursor(btreeTuple, listCursor, opCtx);
        double maxWeight = DoublePointable.getDouble(btreeTuple.getFieldData(invListMaxWeightField),
                btreeTuple.getFieldStart(invListMaxWeightField));
        ((IWeightedInvertedListCursor) listCursor).setMaxWeight(maxWeight);
    }

    private static void writeWeightedBTreeTuple(ArrayTupleBuilder builder, ArrayTupleReference ref,
            IIndexBulkLoader loader, int startPageId, int endPageId, int startOff, int numElements, double maxWeight)
            throws HyracksDataException {
        DataOutput out = builder.getDataOutput();
        try {
            out.writeInt(startPageId);
            builder.addFieldEndOffset();
            out.writeInt(endPageId);
            builder.addFieldEndOffset();
            out.writeInt(startOff);
            builder.addFieldEndOffset();
            out.writeInt(numElements);
            builder.addFieldEndOffset();
            out.writeDouble(maxWeight);
            builder.addFieldEndOffset();
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
        ref.reset(builder.getFieldEndOffsets(), builder.getByteArray());
        loader.add(ref);
    }

    @Override
    public IIndexBulkLoader createBulkLoader(float fillFactor, boolean verifyInput, long numElementsHint,
            boolean checkIfEmptyIndex, ISketchSampler sampler, IPageWriteCallback callback)
            throws HyracksDataException {
        return new WeightedBulkLoader(fillFactor, verifyInput, numElementsHint, checkIfEmptyIndex, rootPageId, sampler,
                callback);
    }

    @Override
    public IIndexBulkLoader createMergeBulkLoader(float fillFactor, boolean verifyInput, long numElementsHint,
            boolean checkIfEmptyIndex, ISketchSampler sampler, IPageWriteCallback callback)
            throws HyracksDataException {
        return new WeightedMergeBulkLoader(fillFactor, verifyInput, numElementsHint, checkIfEmptyIndex, rootPageId,
                sampler, callback);
    }

    public class WeightedBulkLoader extends OnDiskInvertedIndexBulkLoader {
        protected double currentMaxWeight = 0.0;

        public WeightedBulkLoader(float btreeFillFactor, boolean verifyInput, long numElementsHint,
                boolean checkIfEmptyIndex, int startPageId, ISketchSampler sampler, IPageWriteCallback callback)
                throws HyracksDataException {
            super(btreeFillFactor, verifyInput, numElementsHint, checkIfEmptyIndex, startPageId, sampler, callback);
        }

        @Override
        protected void startNewList(ITupleReference tokenTuple) throws HyracksDataException {
            super.startNewList(tokenTuple);
            currentMaxWeight = 0.0;
        }

        @Override
        protected void insertBTreeTuple() throws HyracksDataException {
            writeWeightedBTreeTuple(btreeTupleBuilder, btreeTupleReference, btreeBulkloader, currentInvListStartPageId,
                    currentPageId, currentInvListStartOffset, invListBuilder.getListSize(), currentMaxWeight);
            btreeTupleBuilder.reset();
        }

        @Override
        public void add(ITupleReference tuple) throws HyracksDataException {
            super.add(tuple);
            currentMaxWeight = Math.max(currentMaxWeight, readWeight(tuple));
        }
    }

    @Override
    public OnDiskInvertedIndexAccessor createAccessor(IIndexAccessParameters iap) throws HyracksDataException {
        return new WeightedAccessor(this, iap);
    }

    public class WeightedAccessor extends OnDiskInvertedIndexAccessor {
        public WeightedAccessor(OnDiskInvertedIndex index, IIndexAccessParameters iap) throws HyracksDataException {
            super(index, iap);
        }

        @Override
        protected IInvertedIndexSearcher getSearcher() throws HyracksDataException {
            if (searcher == null) {
                searcher = new WANDSearcher(index, ctx);
            }
            return searcher;
        }
    }

    public class WeightedMergeBulkLoader extends OnDiskInvertedIndexMergeBulkLoader {
        protected double currentMaxWeight = 0.0;

        public WeightedMergeBulkLoader(float btreeFillFactor, boolean verifyInput, long numElementsHint,
                boolean checkIfEmptyIndex, int startPageId, ISketchSampler sampler, IPageWriteCallback callback)
                throws HyracksDataException {
            super(btreeFillFactor, verifyInput, numElementsHint, checkIfEmptyIndex, startPageId, sampler, callback);
        }

        @Override
        protected void startNewList(ITupleReference tokenTuple) throws HyracksDataException {
            super.startNewList(tokenTuple);
            currentMaxWeight = 0.0;
        }

        @Override
        protected void insertBTreeTuple() throws HyracksDataException {
            writeWeightedBTreeTuple(btreeTupleBuilder, btreeTupleReference, btreeBulkloader, currentInvListStartPageId,
                    currentPageId, currentInvListStartOffset, invListBuilder.getListSize(), currentMaxWeight);
            btreeTupleBuilder.reset();
        }

        @Override
        public void add(ITupleReference tuple) throws HyracksDataException {
            super.add(tuple);
            currentMaxWeight = Math.max(currentMaxWeight, readWeight(((TokenKeyPairTuple) tuple).getKeyTuple()));
        }
    }

    private static double readWeight(ITupleReference tuple) {
        int weightField = tuple.getFieldCount() - 1;
        return DoublePointable.getDouble(tuple.getFieldData(weightField), tuple.getFieldStart(weightField));
    }
}
