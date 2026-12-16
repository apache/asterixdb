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
package org.apache.hyracks.ipc.tests;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import org.apache.hyracks.api.network.TrafficCounter;
import org.apache.hyracks.ipc.api.IIPCHandle;
import org.apache.hyracks.ipc.api.IIPCI;
import org.apache.hyracks.ipc.api.IPCPerformanceCounters;
import org.apache.hyracks.ipc.api.RPCInterface;
import org.apache.hyracks.ipc.exceptions.IPCException;
import org.apache.hyracks.ipc.impl.IPCSystem;
import org.apache.hyracks.ipc.impl.JavaSerializationBasedPayloadSerializerDeserializer;
import org.apache.hyracks.ipc.sockets.PlainSocketChannelFactory;
import org.junit.Assert;
import org.junit.Test;

public class IPCTest {
    @Test
    public void test() throws Exception {
        IPCSystem server = createServerIPCSystem();
        server.start();
        InetSocketAddress serverAddr = server.getSocketAddress();

        RPCInterface rpci = new RPCInterface();
        IPCSystem client = createClientIPCSystem(rpci);
        client.start();

        IIPCHandle handle = client.getHandle(serverAddr, 0);

        for (int i = 0; i < 100; ++i) {
            Assert.assertEquals(rpci.call(handle, i), 2 * i);
        }

        try {
            rpci.call(handle, "Foo");
            Assert.assertTrue(false);
        } catch (Exception e) {
            Assert.assertTrue(true);
        }
    }

    @Test
    public void countsBytesPerPeer() throws Exception {
        IPCSystem server = createServerIPCSystem();
        server.start();
        RPCInterface rpci = new RPCInterface();
        IPCSystem client = createClientIPCSystem(rpci);
        client.start();

        IIPCHandle handle = client.getHandle(server.getSocketAddress(), 0);
        for (int i = 0; i < 100; ++i) {
            Assert.assertEquals(2 * i, rpci.call(handle, i));
        }

        for (IPCSystem system : new IPCSystem[] { client, server }) {
            IPCPerformanceCounters counters = system.getPerformanceCounters();
            Map<InetAddress, TrafficCounter> peers = counters.getPeerTraffic().getPeers();
            Assert.assertEquals(peers.keySet().toString(), 1, peers.size());
            TrafficCounter peer = peers.values().iterator().next();
            awaitEqual(counters::getMessageBytesSent, peer::getBytesSent);
            awaitEqual(counters::getMessageBytesReceived, peer::getBytesReceived);
            Assert.assertTrue(peer.getBytesSent() > 0);
            Assert.assertTrue(peer.getBytesReceived() > 0);
        }
        Assert.assertEquals(client.getPerformanceCounters().getMessageBytesSent(),
                server.getPerformanceCounters().getMessageBytesReceived());
    }

    /**
     * The totals and the per-peer counters are bumped one after the other on the selector thread, so give the
     * last update a moment to land.
     */
    private static void awaitEqual(LongSupplier expected, LongSupplier actual) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (expected.getAsLong() != actual.getAsLong() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        Assert.assertEquals(expected.getAsLong(), actual.getAsLong());
    }

    private IPCSystem createServerIPCSystem() throws IOException {
        final ExecutorService executor = Executors.newCachedThreadPool();
        IIPCI ipci = new IIPCI() {
            @Override
            public void deliverIncomingMessage(IIPCHandle handle, long mid, long rmid, Object payload) {
                executor.execute(() -> {
                    try {
                        handle.send(mid, (int) payload * 2, null);
                    } catch (Exception e) {
                        try {
                            handle.send(mid, null, e);
                        } catch (IPCException e1) {
                            e1.printStackTrace();
                        }
                    }
                });
            }

            @Override
            public void onError(IIPCHandle handle, long mid, long rmid, Exception exception) {
                exception.printStackTrace();
            }
        };
        return new IPCSystem(new InetSocketAddress("127.0.0.1", 0), PlainSocketChannelFactory.INSTANCE, ipci,
                new JavaSerializationBasedPayloadSerializerDeserializer(), executor);
    }

    private IPCSystem createClientIPCSystem(RPCInterface rpci) throws IOException {
        final ExecutorService executor = Executors.newCachedThreadPool();
        return new IPCSystem(new InetSocketAddress("127.0.0.1", 0), PlainSocketChannelFactory.INSTANCE, rpci,
                new JavaSerializationBasedPayloadSerializerDeserializer(), executor);
    }
}
