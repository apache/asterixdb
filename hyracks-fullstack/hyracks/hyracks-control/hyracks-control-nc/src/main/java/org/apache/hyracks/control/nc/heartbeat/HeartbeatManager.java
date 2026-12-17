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

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

import org.apache.hyracks.api.control.CcId;
import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.control.common.heartbeat.HeartbeatData;
import org.apache.hyracks.control.nc.CcConnection;
import org.apache.hyracks.control.nc.NodeControllerService;
import org.apache.hyracks.util.ExitUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class HeartbeatManager {
    private static final Logger LOGGER = LogManager.getLogger();
    private final NodeControllerService ncs;
    private final CcConnection ccc;
    private final Thread hbThread;
    private final CcId ccId;
    private final HeartbeatAckTracker ackTracker;

    private HeartbeatManager(NodeControllerService ncs, CcConnection ccc, HeartbeatData hbData,
            InetSocketAddress ncAddress) {
        this.ncs = ncs;
        this.ccc = ccc;
        ackTracker = new HeartbeatAckTracker(ccc.getNodeParameters().getHeartbeatMaxMisses());
        hbThread = new Thread(
                new HeartbeatTask(ncs.getId(), hbData, ccc.getClusterControllerService(),
                        ccc.getNodeParameters().getHeartbeatPeriod(), ncAddress, ackTracker, this::ackLimitReached),
                ncs.getId() + "-Heartbeat");
        hbThread.setPriority(Thread.MAX_PRIORITY);
        hbThread.setDaemon(true);
        ccId = ccc.getCcId();
    }

    public static HeartbeatManager init(NodeControllerService ncs, CcConnection ccc, HeartbeatData hbData,
            InetSocketAddress ncAddress) {
        HeartbeatManager hbMgr = new HeartbeatManager(ncs, ccc, hbData, ncAddress);
        hbMgr.start();
        return hbMgr;
    }

    public void shutdown() {
        hbThread.interrupt();
    }

    public void start() {
        hbThread.start();
    }

    public void notifyAck(HyracksDataException exception) {
        LOGGER.debug("ack rec'd from {} w/ exception: {}", ccId::toString, () -> String.valueOf(exception));
        // a negative ack counts too: either kind shows the CC is hearing us
        ackTracker.ackReceived();
        if (exception != null && exception.matches(ErrorCode.NO_SUCH_NODE)) {
            LOGGER.info("{} indicates it does not recognize us; force a reconnect", ccId);
            try {
                ccc.forceReregister(ncs);
                // heartbeats sent while the registration was pending had no registered node to be acked against
                ackTracker.ackReceived();
            } catch (Exception e) {
                LOGGER.warn("ignoring exception attempting to re-register with {}", ccId, e);
            }
        }
    }

    public HeartbeatAckTracker getAckTracker() {
        return ackTracker;
    }

    private void ackLimitReached() {
        long silentMillis = TimeUnit.NANOSECONDS.toMillis(ackTracker.getNanosSinceLastAck());
        if (shouldHalt(ncs, ccId)) {
            // the CC will have failed this node by now, and nothing short of an ack would tell us otherwise
            LOGGER.fatal("{} has not acked any of our last {} heartbeats (last ack {}ms ago); halting", ccId,
                    ackTracker.getUnackedHeartbeats(), silentMillis);
            ExitUtil.halt(ExitUtil.EC_NC_HEARTBEATS_UNACKNOWLEDGED);
        } else {
            LOGGER.warn("{} has not acked any of our last {} heartbeats (last ack {}ms ago)", ccId,
                    ackTracker.getUnackedHeartbeats(), silentMillis);
        }
    }

    /**
     * A node that is stopping no longer processes acks (they are dispatched to its executor, which is shut down
     * first), yet keeps sending heartbeats until it has stopped; its silence says nothing about the CC, so it is
     * never halted for it.
     */
    static boolean shouldHalt(NodeControllerService ncs, CcId ccId) {
        return !ncs.isStopping() && ccId.equals(ncs.getPrimaryCcId());
    }
}
