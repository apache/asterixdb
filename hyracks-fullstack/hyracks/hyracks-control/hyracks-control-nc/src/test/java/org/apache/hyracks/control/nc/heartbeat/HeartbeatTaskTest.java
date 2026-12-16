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
package org.apache.hyracks.control.nc.heartbeat;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.net.InetSocketAddress;

import org.apache.hyracks.control.common.base.IClusterController;
import org.apache.hyracks.control.common.heartbeat.HeartbeatData;
import org.apache.hyracks.ipc.exceptions.IPCException;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.InOrder;

public class HeartbeatTaskTest {

    private static final String NODE = "nc1";
    private static final int MAX_MISSES = 3;
    private static final InetSocketAddress NC_ADDRESS = new InetSocketAddress("127.0.0.1", 9115);

    private final IClusterController cc = mock(IClusterController.class);
    private final Runnable ackLimitAction = mock(Runnable.class);
    private final HeartbeatData hbData = new HeartbeatData();
    private final HeartbeatAckTracker tracker = new HeartbeatAckTracker(MAX_MISSES);
    private final HeartbeatTask task = new HeartbeatTask(NODE, hbData, cc, 10000, NC_ADDRESS, tracker, ackLimitAction);

    @Test
    public void actionRunsOnceMaxMissesHeartbeatsHaveGoneUnacked() throws Exception {
        for (int i = 0; i < MAX_MISSES; i++) {
            Assert.assertTrue(task.runOnce());
        }
        verify(ackLimitAction, never()).run();

        task.runOnce();
        InOrder order = inOrder(cc, ackLimitAction);
        order.verify(cc, times(MAX_MISSES)).nodeHeartbeat(NODE, hbData, NC_ADDRESS);
        order.verify(ackLimitAction).run();
        order.verify(cc).nodeHeartbeat(NODE, hbData, NC_ADDRESS);
    }

    @Test
    public void ackedHeartbeatsNeverRunTheAction() throws Exception {
        for (int i = 0; i < MAX_MISSES * 4; i++) {
            task.runOnce();
            tracker.ackReceived();
        }
        verify(ackLimitAction, never()).run();
    }

    @Test
    public void lateAckSparesTheNode() throws Exception {
        for (int i = 0; i < MAX_MISSES; i++) {
            task.runOnce();
        }
        tracker.ackReceived();
        task.runOnce();
        verify(ackLimitAction, never()).run();
    }

    @Test
    public void failedSendIsNotCountedAsUnacked() throws Exception {
        doThrow(new IPCException("not connected")).when(cc).nodeHeartbeat(any(), any(), any());
        for (int i = 0; i < MAX_MISSES * 4; i++) {
            Assert.assertFalse(task.runOnce());
        }
        Assert.assertEquals(0, tracker.getUnackedHeartbeats());
        verify(ackLimitAction, never()).run();
    }
}
