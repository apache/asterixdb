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

import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInPlaceInvertedIndex;

public abstract class AbstractTOccurrenceSearcher extends AbstractInvertedIndexSearcher {

    protected final InvertedListMerger invListMerger;
    protected int occurrenceThreshold;

    public AbstractTOccurrenceSearcher(IInPlaceInvertedIndex invIndex, IHyracksTaskContext ctx)
            throws HyracksDataException {
        super(invIndex, ctx);
        this.invListMerger = new InvertedListMerger(ctx, invIndex, bufferManager);
    }

    public int getOccurrenceThreshold() {
        return occurrenceThreshold;
    }

    @Override
    protected void prepareSearch() throws HyracksDataException {
        super.prepareSearch();
        invListMerger.prepareMerge();
    }

    @Override
    public void destroy() throws HyracksDataException {
        try {
            super.destroy();
        } finally {
            // Releases the frames of the two intermediate search result.
            invListMerger.close();
        }
    }
}
