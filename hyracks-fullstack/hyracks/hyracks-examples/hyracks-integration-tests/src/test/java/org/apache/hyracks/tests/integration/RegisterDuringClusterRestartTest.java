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
package org.apache.hyracks.tests.integration;

import static org.apache.hyracks.util.file.FileUtil.joinPath;

import java.io.File;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.hyracks.control.cc.ClusterControllerService;
import org.apache.hyracks.control.common.controllers.CCConfig;
import org.apache.hyracks.control.common.controllers.NCConfig;
import org.apache.hyracks.control.common.shutdown.ShutdownRun;
import org.apache.hyracks.control.nc.NodeControllerService;
import org.junit.Assert;
import org.junit.Test;

/**
 * A node which restarts faster than the CC during a cluster restart finds the old CC still shutting down.
 */
public class RegisterDuringClusterRestartTest {

    private static final String NC_ID = "nc1";
    private static final int CLIENT_PORT = 39010;
    private static final int CLUSTER_PORT = 39011;

    @Test(timeout = 120000)
    public void nodeWaitsForTheNextCc() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        NodeControllerService nc = new NodeControllerService(ncConfig());
        ClusterControllerService newCc = null;
        ClusterControllerService oldCc = startCc();
        try {
            // every node has acknowledged the shutdown
            oldCc.setShutdownRun(new ShutdownRun(Collections.emptySet()));
            Future<?> ncStart = executor.submit(() -> {
                nc.start();
                return null;
            });
            TimeUnit.SECONDS.sleep(3);
            Assert.assertFalse("node did not wait for the next CC", ncStart.isDone());
            Assert.assertTrue(oldCc.getNodeManager().getAllNodeIds().isEmpty());

            oldCc.stop();
            oldCc = null;
            // longer than the node would retry to connect to a CC which is not known to be restarting
            TimeUnit.SECONDS.sleep(4);
            Assert.assertFalse("node did not wait for the next CC", ncStart.isDone());

            newCc = startCc();
            ncStart.get(60, TimeUnit.SECONDS);
            Assert.assertEquals(Set.of(NC_ID), new HashSet<>(newCc.getNodeManager().getAllNodeIds()));
        } finally {
            nc.stop();
            executor.shutdownNow();
            if (oldCc != null) {
                oldCc.stop();
            }
            if (newCc != null) {
                newCc.stop();
            }
        }
    }

    private static ClusterControllerService startCc() throws Exception {
        CCConfig ccConfig = new CCConfig();
        ccConfig.setClientListenAddress("127.0.0.1");
        ccConfig.setClientListenPort(CLIENT_PORT);
        ccConfig.setClusterListenAddress("127.0.0.1");
        ccConfig.setClusterListenPort(CLUSTER_PORT);
        ccConfig.setConsoleListenPort(0);
        File ccRoot =
                new File(joinPath("target", "ClusterController", RegisterDuringClusterRestartTest.class.getName()));
        ccRoot.mkdirs();
        ccConfig.setRootDir(ccRoot.getAbsolutePath());
        ClusterControllerService cc = new ClusterControllerService(ccConfig);
        cc.start();
        return cc;
    }

    private static NCConfig ncConfig() throws Exception {
        NCConfig ncConfig = new NCConfig(NC_ID);
        ncConfig.setClusterAddress("127.0.0.1");
        ncConfig.setClusterPort(CLUSTER_PORT);
        ncConfig.setClusterListenAddress("127.0.0.1");
        ncConfig.setDataListenAddress("127.0.0.1");
        ncConfig.setResultListenAddress("127.0.0.1");
        ncConfig.setIODevices(
                new String[] { joinPath(System.getProperty("user.dir"), "target", "restart-test", "device0") });
        return ncConfig;
    }
}
