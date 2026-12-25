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

import java.net.InetSocketAddress;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.hyracks.api.client.ClusterControllerInfo;
import org.apache.hyracks.api.client.HyracksClientInterfaceFunctions;
import org.apache.hyracks.api.control.CcId;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.ipc.api.IIPCHandle;
import org.apache.hyracks.ipc.api.IIPCI;
import org.apache.hyracks.ipc.exceptions.IPCException;
import org.apache.hyracks.ipc.impl.HyracksConnection;
import org.apache.hyracks.ipc.impl.IPCSystem;
import org.apache.hyracks.ipc.impl.JavaSerializationBasedPayloadSerializerDeserializer;
import org.apache.hyracks.ipc.sockets.PlainSocketChannelFactory;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

public class HyracksConnectionTest {

    private static final String UNINTERRUPTIBLE_THREAD_PREFIX = "HyracksConnection Uninterrubtible thread";

    private static final JobId UNANSWERED_JOB = new JobId(99);

    private final CountDownLatch unansweredCancelReceived = new CountDownLatch(1);
    private final CountDownLatch releaseServer = new CountDownLatch(1);

    private final ExecutorService serverExecutor = Executors.newCachedThreadPool();
    private IPCSystem server;

    @Before
    public void startServer() throws Exception {
        server = new IPCSystem(new InetSocketAddress("127.0.0.1", 0), PlainSocketChannelFactory.INSTANCE,
                new ClusterControllerStub(), new JavaSerializationBasedPayloadSerializerDeserializer(), serverExecutor);
        server.start();
    }

    @After
    public void stopServer() {
        releaseServer.countDown();
        server.stop();
        serverExecutor.shutdownNow();
    }

    @Test
    public void closeStopsTheUninterruptibleThreads() throws Exception {
        long before = countUninterruptibleThreads();
        for (int i = 0; i < 5; i++) {
            connect().close();
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (countUninterruptibleThreads() > before && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        Assert.assertEquals(before, countUninterruptibleThreads());
    }

    @Test(timeout = 30000)
    public void requestAfterCloseFailsInsteadOfHanging() throws Exception {
        HyracksConnection connection = connect();
        connection.cancelJob(new JobId(1));
        connection.close();
        try {
            connection.cancelJob(new JobId(2));
            Assert.fail("Expected cancelJob to fail on a closed connection");
        } catch (Exception e) {
            // expected
        }
    }

    @Test(timeout = 30000)
    public void closeReleasesRunningAndQueuedRequests() throws Exception {
        HyracksConnection connection = connect();
        ExecutorService callers = Executors.newFixedThreadPool(2);
        try {
            Future<?> running = callers.submit(() -> {
                connection.cancelJob(UNANSWERED_JOB);
                return null;
            });
            unansweredCancelReceived.await();
            Future<?> queued = callers.submit(() -> {
                connection.cancelJob(new JobId(2));
                return null;
            });
            // let the second request reach the queue behind the unanswered one
            Thread.sleep(500);
            connection.close();
            assertFails(running);
            assertFails(queued);
        } finally {
            callers.shutdownNow();
        }
    }

    private static void assertFails(Future<?> call) throws InterruptedException {
        try {
            call.get();
            Assert.fail("Expected the request to fail once the connection was closed");
        } catch (ExecutionException e) {
            // expected
        }
    }

    private HyracksConnection connect() throws Exception {
        InetSocketAddress address = server.getSocketAddress();
        return new HyracksConnection(address.getHostString(), address.getPort());
    }

    private static long countUninterruptibleThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.isAlive() && t.getName().startsWith(UNINTERRUPTIBLE_THREAD_PREFIX)).count();
    }

    /** Answers the cluster controller info and job cancellation calls that HyracksConnection makes. */
    private class ClusterControllerStub implements IIPCI {
        @Override
        public void deliverIncomingMessage(IIPCHandle handle, long mid, long rmid, Object payload) {
            serverExecutor.execute(() -> {
                try {
                    if (payload instanceof HyracksClientInterfaceFunctions.GetClusterControllerInfoFunction) {
                        InetSocketAddress address = server.getSocketAddress();
                        handle.send(mid, new ClusterControllerInfo(CcId.valueOf(0), address.getHostString(),
                                address.getPort(), 0), null);
                    } else if (payload instanceof HyracksClientInterfaceFunctions.CancelJobFunction) {
                        if (UNANSWERED_JOB
                                .equals(((HyracksClientInterfaceFunctions.CancelJobFunction) payload).getJobId())) {
                            unansweredCancelReceived.countDown();
                            releaseServer.await();
                            return;
                        }
                        handle.send(mid, null, null);
                    } else {
                        handle.send(mid, null, new UnsupportedOperationException(String.valueOf(payload)));
                    }
                } catch (IPCException e) {
                    throw new IllegalStateException(e);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        @Override
        public void onError(IIPCHandle handle, long mid, long rmid, Exception exception) {
            // the client side of these tests does not send errors
        }
    }
}
