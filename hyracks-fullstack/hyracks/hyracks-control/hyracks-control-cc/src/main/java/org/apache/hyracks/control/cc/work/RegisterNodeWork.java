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

import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.Map;

import org.apache.hyracks.api.config.IOption;
import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.control.cc.ClusterControllerService;
import org.apache.hyracks.control.cc.NodeControllerState;
import org.apache.hyracks.control.cc.cluster.INodeManager;
import org.apache.hyracks.control.common.config.ConfigManager;
import org.apache.hyracks.control.common.controllers.NodeParameters;
import org.apache.hyracks.control.common.controllers.NodeRegistration;
import org.apache.hyracks.control.common.ipc.NodeControllerRemoteProxy;
import org.apache.hyracks.control.common.shutdown.ShutdownRun;
import org.apache.hyracks.control.common.work.SynchronizableWork;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class RegisterNodeWork extends SynchronizableWork {
    private static final Logger LOGGER = LogManager.getLogger();

    private final ClusterControllerService ccs;
    private final NodeRegistration reg;
    private final int registrationId;

    public RegisterNodeWork(ClusterControllerService ccs, NodeRegistration reg, int registrationId) {
        this.ccs = ccs;
        this.reg = reg;
        this.registrationId = registrationId;
    }

    @Override
    protected void doRun() throws Exception {
        String id = reg.getNodeId();
        LOGGER.info("registering node: {}", id);
        InetSocketAddress ncAddress = reg.getNodeControllerAddress().toInetSocketAddress();
        NodeControllerRemoteProxy nc =
                new NodeControllerRemoteProxy(ccs.getCcId(), ccs.getClusterIPC().getReconnectingHandle(ncAddress));
        INodeManager nodeManager = ccs.getNodeManager();
        NodeParameters params = new NodeParameters();
        params.setClusterControllerInfo(ccs.getClusterControllerInfo());
        params.setDistributedState(ccs.getContext().getDistributedState());
        params.setHeartbeatPeriod(ccs.getCCConfig().getHeartbeatPeriodMillis());
        params.setHeartbeatMaxMisses(ccs.getCCConfig().getHeartbeatMaxMisses());
        params.setProfileDumpPeriod(ccs.getCCConfig().getProfileDumpPeriod());
        params.setRegistrationId(registrationId);
        if (isRestartedDuringShutdown(nodeManager, id)) {
            LOGGER.info("refusing to register node {}; the cluster is shutting down", id);
            nc.sendRegistrationResult(params,
                    HyracksDataException.create(ErrorCode.CLUSTER_CONTROLLER_UNAVAILABLE, "shutting down"));
            return;
        }
        try {
            NodeControllerState state = new NodeControllerState(nc, reg);
            nodeManager.addNode(id, state);
            final Map<IOption, Object> ncConfiguration = new HashMap<>();
            ConfigManager configManager = ccs.getConfig().getConfigManager();
            state.getConfig().forEach((key, value) -> {
                IOption option = configManager.lookupOption(key);
                if (option == null) {
                    LOGGER.info("discarding unknown option {}", key);
                } else {
                    ncConfiguration.put(option, value);
                }
            });
            LOGGER.info("registered node: {}", id);
            nc.sendRegistrationResult(params, null);
            ccs.getContext().notifyNodeJoin(id, ncConfiguration);
        } catch (Exception e) {
            LOGGER.error("node {} registration failed", id, e);
            nodeManager.removeNode(id);
            nc.sendRegistrationResult(params, e);
        }
    }

    /**
     * A node which starts while the cluster is shutting down belongs to the next incarnation of the cluster. One which
     * has yet to complete its own shutdown is still part of this one, and has to be let back in if it lost its
     * connection, as refusing it would halt it in the middle of its shutdown.
     */
    private boolean isRestartedDuringShutdown(INodeManager nodeManager, String id) {
        ShutdownRun shutdownRun = ccs.getShutdownRun();
        if (shutdownRun == null) {
            return false;
        }
        if (!shutdownRun.isAwaiting(id)) {
            return true;
        }
        // the node may also have died without acknowledging the shutdown, and been started again
        NodeControllerState registered = nodeManager.getNodeControllerState(id);
        return registered != null && registered.getPid() != reg.getPid();
    }

    @Override
    public Level logLevel() {
        return Level.TRACE;
    }
}
