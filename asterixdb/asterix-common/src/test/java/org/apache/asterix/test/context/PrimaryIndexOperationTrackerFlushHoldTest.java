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

import java.util.Collections;

import org.apache.asterix.common.context.DatasetInfo;
import org.apache.asterix.common.context.PrimaryIndexOperationTracker;
import org.apache.asterix.common.storage.IIndexCheckpointManagerProvider;
import org.apache.asterix.common.transactions.ILogManager;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMComponentIdGenerator;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

public class PrimaryIndexOperationTrackerFlushHoldTest {

    private DatasetInfo dsInfo;
    private PrimaryIndexOperationTracker tracker;

    @Before
    public void setUp() {
        dsInfo = Mockito.mock(DatasetInfo.class);
        // no open indexes: a flush which gets as far as scheduling finds nothing to do, but consumes flushOnExit
        Mockito.when(dsInfo.getDatasetPartitionOpenIndexes(Mockito.anyInt())).thenReturn(Collections.emptySet());
        tracker = new PrimaryIndexOperationTracker(1, 0, Mockito.mock(ILogManager.class), dsInfo,
                Mockito.mock(ILSMComponentIdGenerator.class), Mockito.mock(IIndexCheckpointManagerProvider.class));
    }

    @Test
    public void holdCountsAsAnActiveOperation() throws Exception {
        tracker.holdFlush();
        Assert.assertEquals(1, tracker.getNumActiveOperations());
        tracker.releaseFlushHold();
        Assert.assertEquals(0, tracker.getNumActiveOperations());
    }

    @Test
    public void holdDefersARequestedFlushUntilReleased() throws Exception {
        tracker.holdFlush();
        tracker.setFlushOnExit(true);
        tracker.flushIfNeeded();
        Assert.assertTrue("a flush must not be attempted whilst held", tracker.isFlushOnExit());
        Mockito.verify(dsInfo, Mockito.never()).getDatasetPartitionOpenIndexes(Mockito.anyInt());

        tracker.releaseFlushHold();
        Assert.assertFalse("releasing the hold must attempt the requested flush", tracker.isFlushOnExit());
        Mockito.verify(dsInfo, Mockito.atLeastOnce()).getDatasetPartitionOpenIndexes(Mockito.anyInt());
    }

    @Test
    public void nestedHoldsDeferUntilTheLastIsReleased() throws Exception {
        tracker.holdFlush();
        tracker.holdFlush();
        tracker.setFlushOnExit(true);
        tracker.releaseFlushHold();
        Assert.assertTrue(tracker.isFlushOnExit());
        tracker.releaseFlushHold();
        Assert.assertFalse(tracker.isFlushOnExit());
    }

    @Test(expected = IllegalStateException.class)
    public void releaseWithoutHoldFails() throws Exception {
        tracker.releaseFlushHold();
    }
}
