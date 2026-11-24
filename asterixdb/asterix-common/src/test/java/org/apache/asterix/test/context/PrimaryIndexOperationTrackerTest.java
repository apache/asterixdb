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
package org.apache.asterix.test.context;

import java.util.Arrays;
import java.util.LinkedHashSet;

import org.apache.asterix.common.context.DatasetInfo;
import org.apache.asterix.common.context.PrimaryIndexOperationTracker;
import org.apache.asterix.common.storage.IIndexCheckpointManagerProvider;
import org.apache.asterix.common.transactions.ILogManager;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMComponentIdGenerator;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIndex;
import org.apache.hyracks.storage.am.lsm.common.impls.FlushOperation;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

public class PrimaryIndexOperationTrackerTest {
    private static final int PARTITION = 0;

    @Test
    public void testClearAbortsEveryIndexWhenOneFails() throws Exception {
        ILSMIndex primary = mockIndex(true);
        ILSMIndex secondary = mockIndex(false);
        HyracksDataException injected = HyracksDataException.create(new IllegalStateException("injected failure"));
        Mockito.doThrow(injected).when(primary).abort();
        PrimaryIndexOperationTracker tracker = newTracker(primary, secondary);
        tracker.getLastFlushOperation().put("flush", Mockito.mock(FlushOperation.class));

        try {
            tracker.clear();
            Assert.fail("clear was expected to fail");
        } catch (HyracksDataException e) {
            Assert.assertSame(injected, e);
        }
        Mockito.verify(secondary).abort();
        Assert.assertTrue(tracker.getLastFlushOperation().isEmpty());
    }

    @Test
    public void testCommitCommitsNoIndexAfterFailedClear() throws Exception {
        ILSMIndex primary = mockIndex(true);
        ILSMIndex secondary = mockIndex(false);
        Mockito.doThrow(HyracksDataException.create(new IllegalStateException("injected failure"))).doNothing()
                .when(secondary).abort();
        // the primary is iterated first, so it would commit before the secondary refused
        PrimaryIndexOperationTracker tracker = newTracker(primary, secondary);
        try {
            tracker.clear();
            Assert.fail("clear was expected to fail");
        } catch (HyracksDataException e) {
            // expected
        }

        try {
            tracker.commit();
            Assert.fail("commit was expected to be refused after a failed clear");
        } catch (HyracksDataException e) {
            Mockito.verify(primary, Mockito.never()).commit();
            Mockito.verify(secondary, Mockito.never()).commit();
        }

        tracker.clear();
        tracker.commit();
        Mockito.verify(primary).commit();
        Mockito.verify(secondary).commit();
    }

    private static PrimaryIndexOperationTracker newTracker(ILSMIndex... indexes) {
        DatasetInfo dsInfo = Mockito.mock(DatasetInfo.class);
        Mockito.when(dsInfo.getDatasetPartitionOpenIndexes(PARTITION))
                .thenReturn(new LinkedHashSet<>(Arrays.asList(indexes)));
        return new PrimaryIndexOperationTracker(1, PARTITION, Mockito.mock(ILogManager.class), dsInfo,
                Mockito.mock(ILSMComponentIdGenerator.class), Mockito.mock(IIndexCheckpointManagerProvider.class));
    }

    private static ILSMIndex mockIndex(boolean primary) throws HyracksDataException {
        ILSMIndex index = Mockito.mock(ILSMIndex.class);
        Mockito.when(index.isPrimaryIndex()).thenReturn(primary);
        // an empty primary memory component makes clear() skip deleting memory components
        Mockito.when(index.isCurrentMutableComponentEmpty()).thenReturn(true);
        return index;
    }
}
