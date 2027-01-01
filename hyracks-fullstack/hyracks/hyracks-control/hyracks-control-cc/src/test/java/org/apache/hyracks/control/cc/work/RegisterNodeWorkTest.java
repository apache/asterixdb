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
package org.apache.hyracks.control.cc.work;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;

import org.apache.hyracks.api.comm.NetworkAddress;
import org.apache.hyracks.api.config.IApplicationConfig;
import org.apache.hyracks.api.control.CcId;
import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.IFormattedException;
import org.apache.hyracks.api.job.resource.NodeCapacity;
import org.apache.hyracks.control.cc.ClusterControllerService;
import org.apache.hyracks.control.cc.NodeControllerState;
import org.apache.hyracks.control.cc.application.CCServiceContext;
import org.apache.hyracks.control.cc.cluster.INodeManager;
import org.apache.hyracks.control.common.config.ConfigManager;
import org.apache.hyracks.control.common.controllers.CCConfig;
import org.apache.hyracks.control.common.controllers.NCConfig;
import org.apache.hyracks.control.common.controllers.NodeRegistration;
import org.apache.hyracks.control.common.heartbeat.HeartbeatSchema;
import org.apache.hyracks.control.common.ipc.CCNCFunctions;
import org.apache.hyracks.control.common.shutdown.ShutdownRun;
import org.apache.hyracks.ipc.api.IIPCHandle;
import org.apache.hyracks.ipc.impl.IPCSystem;
import org.apache.hyracks.util.PidHelper;
import org.junit.Before;
import org.junit.Test;

public class RegisterNodeWorkTest {

    private static final String NODE = "nc1";
    // a registration carries the pid of the process which creates it
    private static final long PID = PidHelper.getPid();
    private static final long OTHER_PID = PID + 1;

    private final ClusterControllerService ccs = mock(ClusterControllerService.class);
    private final INodeManager nodeManager = mock(INodeManager.class);
    private final IIPCHandle ncHandle = mock(IIPCHandle.class);

    @Before
    public void setUp() throws Exception {
        IPCSystem clusterIpc = mock(IPCSystem.class);
        CCConfig ccConfig = mock(CCConfig.class);
        when(ccConfig.getConfigManager()).thenReturn(mock(ConfigManager.class));
        when(clusterIpc.getReconnectingHandle(any())).thenReturn(ncHandle);
        when(ccs.getCcId()).thenReturn(CcId.valueOf(0));
        when(ccs.getClusterIPC()).thenReturn(clusterIpc);
        when(ccs.getNodeManager()).thenReturn(nodeManager);
        when(ccs.getCCConfig()).thenReturn(ccConfig);
        when(ccs.getConfig()).thenReturn(ccConfig);
        when(ccs.getContext()).thenReturn(mock(CCServiceContext.class));
    }

    @Test
    public void registersWhenNotShuttingDown() throws Exception {
        register();
        verifyRegistered();
    }

    @Test
    public void refusesNodeWhichCompletedItsShutdown() throws Exception {
        ShutdownRun shutdownRun = shutdown(NODE);
        nodeIsRegisteredAs(OTHER_PID);
        shutdownRun.notifyShutdown(NODE);
        register();
        verifyRefused();
    }

    /** As pids can repeat, e.g. when it is a container which restarts. */
    @Test
    public void refusesNodeWhichCompletedItsShutdownAndReusedItsPid() throws Exception {
        ShutdownRun shutdownRun = shutdown(NODE);
        nodeIsRegisteredAs(PID);
        shutdownRun.notifyShutdown(NODE);
        register();
        verifyRefused();
    }

    @Test
    public void refusesNodeWhichWasNotPartOfTheCluster() throws Exception {
        shutdown("nc2");
        register();
        verifyRefused();
    }

    @Test
    public void refusesNodeWhichDiedDuringItsShutdown() throws Exception {
        shutdown(NODE);
        nodeIsRegisteredAs(OTHER_PID);
        register();
        verifyRefused();
    }

    @Test
    public void registersNodeWhichReconnectsDuringItsShutdown() throws Exception {
        shutdown(NODE);
        nodeIsRegisteredAs(PID);
        register();
        verifyRegistered();
    }

    @Test
    public void registersNodeDeclaredDeadDuringItsShutdown() throws Exception {
        shutdown(NODE);
        register();
        verifyRegistered();
    }

    private ShutdownRun shutdown(String... nodes) {
        ShutdownRun shutdownRun = new ShutdownRun(List.of(nodes));
        when(ccs.getShutdownRun()).thenReturn(shutdownRun);
        return shutdownRun;
    }

    private void nodeIsRegisteredAs(long pid) {
        NodeControllerState state = mock(NodeControllerState.class);
        when(state.getPid()).thenReturn(pid);
        when(nodeManager.getNodeControllerState(NODE)).thenReturn(state);
    }

    private void register() throws Exception {
        ConfigManager configManager = mock(ConfigManager.class);
        when(configManager.getNodeEffectiveConfig(NODE)).thenReturn(mock(IApplicationConfig.class));
        NCConfig ncConfig = mock(NCConfig.class);
        when(ncConfig.getConfigManager()).thenReturn(configManager);
        NetworkAddress address = new NetworkAddress("127.0.0.1", 9115);
        HeartbeatSchema hbSchema = new HeartbeatSchema(new HeartbeatSchema.GarbageCollectorInfo[0]);
        NodeRegistration reg = new NodeRegistration(address, NODE, ncConfig, address, address, hbSchema, address,
                new NodeCapacity(1, 1));
        new RegisterNodeWork(ccs, reg, 1).doRun();
    }

    private void verifyRegistered() throws Exception {
        verify(nodeManager).addNode(eq(NODE), any());
        verify(ncHandle).send(anyLong(),
                argThat(f -> ((CCNCFunctions.NodeRegistrationResult) f).getException() == null), any());
    }

    private void verifyRefused() throws Exception {
        verify(nodeManager, never()).addNode(any(), any());
        verify(nodeManager, never()).removeNode(any());
        verify(ncHandle)
                .send(anyLong(),
                        argThat(f -> IFormattedException.matches(
                                ((CCNCFunctions.NodeRegistrationResult) f).getException(),
                                ErrorCode.CLUSTER_CONTROLLER_UNAVAILABLE)),
                        any());
    }
}
