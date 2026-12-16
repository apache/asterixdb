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
package org.apache.hyracks.api.network;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Bytes sent to and received from each peer of a transport, keyed by the peer's IP address.
 * <p>
 * Keyed by address rather than by connection, so the totals are monotonic across reconnects and the
 * ephemeral ports of inbound connections collapse onto their host; the number of entries is therefore
 * bounded by the number of distinct peer hosts. Peers that share an address (several nodes on one host)
 * are reported together.
 */
public class PeerTrafficCounters {

    private final ConcurrentMap<InetAddress, TrafficCounter> peers = new ConcurrentHashMap<>();

    /**
     * Returns the counters of the given peer, creating them on first use. Callers on a hot path should
     * resolve these once per connection and keep the result.
     *
     * @param remoteAddress the remote end of a connection; a {@code null} or unresolved address yields
     *                      counters that are not reported
     */
    public TrafficCounter forPeer(InetSocketAddress remoteAddress) {
        InetAddress address = remoteAddress == null ? null : remoteAddress.getAddress();
        return address == null ? new TrafficCounter() : peers.computeIfAbsent(address, a -> new TrafficCounter());
    }

    /**
     * @return a live view of the per-peer counters
     */
    public Map<InetAddress, TrafficCounter> getPeers() {
        return peers;
    }
}
