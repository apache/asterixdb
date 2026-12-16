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

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

/**
 * Tracks the acks a node controller receives for the heartbeats it sends to one cluster controller.
 * <p>
 * The limit is expressed in heartbeats sent rather than in elapsed time, so a pause on this node (during which no
 * heartbeat is sent) cannot by itself exhaust it. Thread-safe: heartbeats are recorded by the heartbeat thread and
 * acks by whichever thread processes them.
 */
public class HeartbeatAckTracker {

    private final int maxMisses;
    private final LongSupplier nanoClock;
    private final AtomicInteger unacked = new AtomicInteger();
    private volatile long lastAckNanos;

    /**
     * @param maxMisses the number of unacknowledged heartbeats at which the limit is reached; 0 or less disables it
     */
    public HeartbeatAckTracker(int maxMisses) {
        this(maxMisses, System::nanoTime);
    }

    HeartbeatAckTracker(int maxMisses, LongSupplier nanoClock) {
        this.maxMisses = maxMisses;
        this.nanoClock = nanoClock;
        this.lastAckNanos = nanoClock.getAsLong();
    }

    public void heartbeatSent() {
        unacked.incrementAndGet();
    }

    /**
     * Records an ack, or any other proof (such as a completed registration) that the cluster controller is hearing
     * this node.
     */
    public void ackReceived() {
        lastAckNanos = nanoClock.getAsLong();
        unacked.set(0);
    }

    /**
     * @return true if as many heartbeats as the cluster controller would tolerate missing have been sent since the
     *         last ack
     */
    public boolean isLimitReached() {
        return maxMisses > 0 && unacked.get() >= maxMisses;
    }

    public int getUnackedHeartbeats() {
        return unacked.get();
    }

    public int getMaxMisses() {
        return maxMisses;
    }

    /**
     * @return the time since the last ack, or since tracking began if none has been received
     */
    public long getNanosSinceLastAck() {
        return nanoClock.getAsLong() - lastAckNanos;
    }
}
