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

import java.util.ArrayList;
import java.util.List;

import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.value.ISerializerDeserializer;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.dataflow.common.data.marshalling.IntegerSerializerDeserializer;
import org.apache.hyracks.dataflow.common.data.marshalling.UTF8StringSerializerDeserializer;
import org.apache.hyracks.dataflow.common.utils.TupleUtils;
import org.apache.hyracks.dataflow.std.buffermanager.DeallocatableFramePool;
import org.apache.hyracks.dataflow.std.buffermanager.FramePoolBackedFrameBufferManager;
import org.apache.hyracks.dataflow.std.buffermanager.ISimpleFrameBufferManager;
import org.apache.hyracks.storage.am.config.AccessMethodTestsConfig;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInvertedIndex;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInvertedIndexAccessor;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInvertedListCursor;
import org.apache.hyracks.storage.am.lsm.invertedindex.common.LSMInvertedIndexTestHarness;
import org.apache.hyracks.storage.am.lsm.invertedindex.search.InvertedIndexFinalSearchResult;
import org.apache.hyracks.storage.am.lsm.invertedindex.search.InvertedListMerger;
import org.apache.hyracks.storage.am.lsm.invertedindex.util.LSMInvertedIndexTestContext.InvertedIndexType;
import org.apache.hyracks.storage.am.lsm.invertedindex.util.LSMInvertedIndexTestUtils;
import org.apache.hyracks.storage.am.lsm.invertedindex.util.LSMInvertedIndexTestUtils.HyracksTaskTestContext;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Deletes elements of in-memory inverted lists at the point where a concurrent writer can do so during a search: after
 * the size of each list was taken, and before the lists are read.
 */
public class InvertedListMergerConcurrentDeleteTest {

    private static final ISerializerDeserializer<?> STRING_SERDE = new UTF8StringSerializerDeserializer();
    private static final ISerializerDeserializer<?>[] TOKEN_SERDES = { STRING_SERDE };
    private static final ISerializerDeserializer<?>[] DOCUMENT_SERDES =
            { STRING_SERDE, IntegerSerializerDeserializer.INSTANCE };
    private static final int NUM_DOCS = 10;

    private final LSMInvertedIndexTestHarness harness = new LSMInvertedIndexTestHarness();
    private IInvertedIndex index;
    private IInvertedIndexAccessor accessor;
    private List<IInvertedListCursor> cursors;

    @Before
    public void setUp() throws Exception {
        harness.setUp();
        var testCtx = LSMInvertedIndexTestUtils.createWordInvIndexTestContext(harness, InvertedIndexType.INMEMORY);
        index = (IInvertedIndex) testCtx.getIndex();
        index.create();
        index.activate();
        accessor = (IInvertedIndexAccessor) testCtx.getIndexAccessor();
        for (int i = 0; i < NUM_DOCS; i++) {
            accessor.insert(document("alpha beta", i));
        }
        cursors = new ArrayList<>();
        for (String token : List.of("alpha", "beta")) {
            IInvertedListCursor cursor = accessor.createInvertedListCursor();
            accessor.openInvertedListCursor(cursor, TupleUtils.createTuple(TOKEN_SERDES, token));
            Assert.assertEquals(NUM_DOCS, cursor.size());
            cursors.add(cursor);
        }
    }

    @After
    public void tearDown() throws Exception {
        index.deactivate();
        index.destroy();
        harness.tearDown();
    }

    @Test
    public void prefixListsUnchanged() throws Exception {
        Assert.assertEquals(NUM_DOCS, merge(1, 2));
    }

    @Test
    public void prefixListsEmptied() throws Exception {
        delete("alpha beta", 0);
        Assert.assertEquals(0, merge(1, 2));
    }

    @Test
    public void prefixListsShortened() throws Exception {
        delete("alpha beta", 4);
        Assert.assertEquals(4, merge(1, 2));
    }

    @Test
    public void suffixListUnchanged() throws Exception {
        Assert.assertEquals(NUM_DOCS, merge(2, 1));
    }

    @Test
    public void suffixListEmptied() throws Exception {
        delete("beta", 0);
        Assert.assertEquals(0, merge(2, 1));
    }

    @Test
    public void suffixListShortened() throws Exception {
        delete("beta", 4);
        Assert.assertEquals(4, merge(2, 1));
    }

    private void delete(String tokens, int firstDoc) throws HyracksDataException {
        for (int i = firstDoc; i < NUM_DOCS; i++) {
            accessor.delete(document(tokens, i));
        }
    }

    private int merge(int occurrenceThreshold, int numPrefixLists) throws HyracksDataException {
        IHyracksTaskContext ctx = new HyracksTaskTestContext();
        ISimpleFrameBufferManager bufferManager = new FramePoolBackedFrameBufferManager(new DeallocatableFramePool(ctx,
                AccessMethodTestsConfig.LSM_INVINDEX_SEARCH_FRAME_LIMIT * ctx.getInitialFrameSize()));
        InvertedIndexFinalSearchResult result =
                new InvertedIndexFinalSearchResult(index.getInvListTypeTraits(), ctx, bufferManager, null, null);
        InvertedListMerger merger = new InvertedListMerger(ctx, index, bufferManager);
        Assert.assertTrue(merger.merge(cursors, occurrenceThreshold, numPrefixLists, result));
        return result.getNumResults();
    }

    private static ITupleReference document(String tokens, int id) throws HyracksDataException {
        return TupleUtils.createTuple(DOCUMENT_SERDES, tokens, id);
    }
}
