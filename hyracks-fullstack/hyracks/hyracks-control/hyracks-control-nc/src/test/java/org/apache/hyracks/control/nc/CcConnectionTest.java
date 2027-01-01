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
package org.apache.hyracks.control.nc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.net.InetSocketAddress;

import org.apache.hyracks.api.client.ClusterControllerInfo;
import org.apache.hyracks.api.control.CcId;
import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.HyracksException;
import org.apache.hyracks.control.common.base.IClusterController;
import org.apache.hyracks.control.common.controllers.NodeParameters;
import org.junit.Assert;
import org.junit.Test;

public class CcConnectionTest {

    private static final CcId CC_ID = CcId.valueOf(0);

    private final IClusterController ccs = mock(IClusterController.class);
    private final CcConnection ccc = new CcConnection(ccs, new InetSocketAddress("127.0.0.1", 9112));

    @Test
    public void registers() throws Exception {
        ccRepliesWith(null);
        Assert.assertEquals(CC_ID, register(true));
    }

    @Test(timeout = 30000)
    public void refusalIsReportedToCaller() throws Exception {
        ccRepliesWith(HyracksDataException.create(ErrorCode.CLUSTER_CONTROLLER_UNAVAILABLE, "shutting down"));
        assertCcUnavailable(true);
    }

    @Test(timeout = 30000)
    public void lostConnectionIsReportedToCaller() throws Exception {
        assertCcUnavailable(false);
    }

    @Test
    public void replyCountsEvenIfConnectionIsLost() throws Exception {
        ccRepliesWith(null);
        Assert.assertEquals(CC_ID, register(false));
    }

    private void assertCcUnavailable(boolean connected) throws Exception {
        try {
            register(connected);
            Assert.fail("registration should have failed");
        } catch (HyracksException e) {
            Assert.assertTrue(String.valueOf(e), e.matches(ErrorCode.CLUSTER_CONTROLLER_UNAVAILABLE));
        }
    }

    private CcId register(boolean connected) throws Exception {
        return ccc.registerNode(null, 1, () -> connected);
    }

    private void ccRepliesWith(Exception failure) throws Exception {
        NodeParameters params = new NodeParameters();
        params.setClusterControllerInfo(new ClusterControllerInfo(CC_ID, "127.0.0.1", 9113, 9114));
        doAnswer(invocation -> {
            ccc.setNodeRegistrationResult(params, failure);
            return null;
        }).when(ccs).registerNode(any(), anyInt());
    }
}
