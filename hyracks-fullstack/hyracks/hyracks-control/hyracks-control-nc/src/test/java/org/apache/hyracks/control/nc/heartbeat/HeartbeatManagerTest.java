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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.hyracks.api.control.CcId;
import org.apache.hyracks.control.nc.NodeControllerService;
import org.junit.Assert;
import org.junit.Test;

public class HeartbeatManagerTest {

    private static final CcId PRIMARY = CcId.valueOf(0);
    private static final CcId SECONDARY = CcId.valueOf(1);

    private final NodeControllerService ncs = mock(NodeControllerService.class);

    public HeartbeatManagerTest() {
        when(ncs.getPrimaryCcId()).thenReturn(PRIMARY);
    }

    @Test
    public void runningNodeHaltsForItsPrimaryCc() {
        Assert.assertTrue(HeartbeatManager.shouldHalt(ncs, PRIMARY));
    }

    @Test
    public void runningNodeDoesNotHaltForAnotherCc() {
        Assert.assertFalse(HeartbeatManager.shouldHalt(ncs, SECONDARY));
    }

    @Test
    public void stoppingNodeDoesNotHalt() {
        when(ncs.isStopping()).thenReturn(true);
        Assert.assertFalse(HeartbeatManager.shouldHalt(ncs, PRIMARY));
    }
}
