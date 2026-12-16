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

import java.util.concurrent.atomic.AtomicLong;

import org.junit.Assert;
import org.junit.Test;

public class HeartbeatAckTrackerTest {

    private final AtomicLong clock = new AtomicLong(1000);

    @Test
    public void limitIsReachedOnlyAfterMaxMissesUnackedHeartbeats() {
        HeartbeatAckTracker tracker = new HeartbeatAckTracker(3, clock::get);
        Assert.assertFalse(tracker.isLimitReached());
        tracker.heartbeatSent();
        tracker.heartbeatSent();
        Assert.assertFalse(tracker.isLimitReached());
        tracker.heartbeatSent();
        Assert.assertTrue(tracker.isLimitReached());
        Assert.assertEquals(3, tracker.getUnackedHeartbeats());
    }

    @Test
    public void ackStartsTheCountAgain() {
        HeartbeatAckTracker tracker = new HeartbeatAckTracker(2, clock::get);
        tracker.heartbeatSent();
        tracker.heartbeatSent();
        Assert.assertTrue(tracker.isLimitReached());
        tracker.ackReceived();
        Assert.assertFalse(tracker.isLimitReached());
        Assert.assertEquals(0, tracker.getUnackedHeartbeats());
        tracker.heartbeatSent();
        Assert.assertFalse(tracker.isLimitReached());
    }

    @Test
    public void zeroMaxMissesDisablesTheLimit() {
        HeartbeatAckTracker tracker = new HeartbeatAckTracker(0, clock::get);
        for (int i = 0; i < 100; i++) {
            tracker.heartbeatSent();
        }
        Assert.assertFalse(tracker.isLimitReached());
        Assert.assertEquals(100, tracker.getUnackedHeartbeats());
    }

    @Test
    public void elapsedTimeAloneDoesNotReachTheLimit() {
        HeartbeatAckTracker tracker = new HeartbeatAckTracker(2, clock::get);
        tracker.heartbeatSent();
        clock.addAndGet(Long.MAX_VALUE / 2);
        Assert.assertFalse(tracker.isLimitReached());
    }

    @Test
    public void timeSinceLastAckIsMeasuredFromCreationUntilAnAckArrives() {
        HeartbeatAckTracker tracker = new HeartbeatAckTracker(2, clock::get);
        clock.addAndGet(500);
        Assert.assertEquals(500, tracker.getNanosSinceLastAck());
        tracker.ackReceived();
        Assert.assertEquals(0, tracker.getNanosSinceLastAck());
        clock.addAndGet(70);
        Assert.assertEquals(70, tracker.getNanosSinceLastAck());
    }
}
