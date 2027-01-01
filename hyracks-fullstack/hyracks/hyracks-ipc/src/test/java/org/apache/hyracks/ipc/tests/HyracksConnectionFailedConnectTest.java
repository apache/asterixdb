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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.hyracks.ipc.impl.HyracksConnection;
import org.junit.Test;

/**
 * A client keeps trying to connect for as long as the cluster controller is away, so whatever a failed attempt leaves
 * running accumulates for the life of the process.
 */
public class HyracksConnectionFailedConnectTest {

    private static final String NETWORK_THREAD_PREFIX = "IPC Network Listener Thread";

    @Test(timeout = 60000)
    public void failureToConnectStopsNetworkThread() throws Exception {
        String host = InetAddress.getLoopbackAddress().getHostAddress();
        int port = unusedPort();
        Set<Thread> preexisting = Set.copyOf(Thread.getAllStackTraces().keySet());
        for (int i = 0; i < 3; i++) {
            Exception e = assertThrows(Exception.class, () -> new HyracksConnection(host, port));
            assertEquals("Connection failed to /" + host + ":" + port, rootCause(e).getMessage());
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!newNetworkThreads(preexisting).isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(List.of(), newNetworkThreads(preexisting));
    }

    private static int unusedPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        }
    }

    private static Throwable rootCause(Throwable th) {
        Throwable root = th;
        while (root.getCause() != null) {
            root = root.getCause();
        }
        return root;
    }

    private static List<String> newNetworkThreads(Set<Thread> preexisting) {
        return Thread.getAllStackTraces().keySet().stream().filter(t -> !preexisting.contains(t)).map(Thread::getName)
                .filter(name -> name.startsWith(NETWORK_THREAD_PREFIX)).collect(Collectors.toList());
    }
}
