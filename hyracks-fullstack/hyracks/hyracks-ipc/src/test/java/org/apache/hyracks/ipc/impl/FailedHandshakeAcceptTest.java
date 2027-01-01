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
package org.apache.hyracks.ipc.impl;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import org.apache.hyracks.api.network.ISocketChannel;
import org.apache.hyracks.api.network.ISocketChannelFactory;
import org.junit.Test;

/**
 * A handshake which fails cancels its selection key off the network thread, so the network thread can select a key and
 * then find it cancelled. That must not keep it from accepting a connection which was selected in the same pass.
 */
public class FailedHandshakeAcceptTest {

    // the order in which selected keys are processed is arbitrary: with this many keys to be cancelled, it is all but
    // certain that at least one of them precedes the key of the listening socket
    private static final int NUM_REFUSED = 64;
    private static final int TIMEOUT_SEC = 30;

    private final Semaphore handshakes = new Semaphore(0);
    private final CountDownLatch refuse = new CountDownLatch(1);
    private final Semaphore heldAccepts = new Semaphore(0);
    private final CountDownLatch releaseAccept = new CountDownLatch(1);
    private volatile boolean holdAccept;

    @Test(timeout = 4 * TIMEOUT_SEC * 1000)
    public void acceptsAfterKeysAreCancelledWhileSelected() throws Exception {
        ExecutorService executor = Executors.newCachedThreadPool(r -> {
            Thread thread = new Thread(r);
            thread.setDaemon(true);
            return thread;
        });
        IPCSystem system = new IPCSystem(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0),
                new TestChannelFactory(), null, null, executor);
        List<Socket> sockets = new ArrayList<>();
        try {
            system.start();
            InetSocketAddress address = system.getSocketAddress();
            for (int i = 0; i < NUM_REFUSED; i++) {
                sockets.add(connect(address));
            }
            awaitPermits(handshakes, NUM_REFUSED);

            // hold the network thread, so that everything below is selected in a single pass
            holdAccept = true;
            sockets.add(connect(address));
            awaitPermits(heldAccepts, 1);
            holdAccept = false;
            for (int i = 0; i < NUM_REFUSED; i++) {
                sockets.get(i).getOutputStream().write(0);
            }
            sockets.add(connect(address));

            // the network thread needs this monitor in between selecting the keys, and processing them
            synchronized (system.getConnectionManager()) {
                releaseAccept.countDown();
                awaitNetworkThreadBlockedOn(system.getConnectionManager());
                refuse.countDown();
                for (int i = 0; i < NUM_REFUSED; i++) {
                    // the key is cancelled before the channel is closed
                    awaitClosed(sockets.get(i));
                }
            }
            // the held connection, and the one which was pending when the keys were cancelled
            awaitPermits(handshakes, 2);
        } finally {
            releaseAccept.countDown();
            refuse.countDown();
            for (Socket socket : sockets) {
                socket.close();
            }
            system.stop();
            executor.shutdownNow();
        }
    }

    private static Socket connect(InetSocketAddress address) throws IOException {
        Socket socket = new Socket();
        socket.setSoTimeout((int) TimeUnit.SECONDS.toMillis(TIMEOUT_SEC));
        socket.connect(address);
        return socket;
    }

    private static void awaitPermits(Semaphore semaphore, int permits) throws InterruptedException {
        assertTrue("got " + semaphore.availablePermits() + " of " + permits,
                semaphore.tryAcquire(permits, TIMEOUT_SEC, TimeUnit.SECONDS));
    }

    private static void awaitClosed(Socket socket) {
        try {
            assertEquals(-1, socket.getInputStream().read());
        } catch (SocketTimeoutException e) {
            throw new AssertionError("connection was not closed", e);
        } catch (IOException e) {
            // reset, as the peer closed it with unread data
        }
    }

    private static void awaitNetworkThreadBlockedOn(Object monitor) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SEC);
        while (System.nanoTime() < deadline) {
            for (ThreadInfo info : ManagementFactory.getThreadMXBean().dumpAllThreads(false, false)) {
                LockInfo lock = info.getLockInfo();
                if (info.getThreadState() == Thread.State.BLOCKED && lock != null
                        && lock.getIdentityHashCode() == System.identityHashCode(monitor)) {
                    return;
                }
            }
            Thread.sleep(10);
        }
        throw new AssertionError("the network thread did not select the pending keys");
    }

    private class TestChannelFactory implements ISocketChannelFactory {
        @Override
        public ISocketChannel createServerChannel(SocketChannel channel) {
            if (holdAccept) {
                heldAccepts.release();
                awaitLatch(releaseAccept);
            }
            return new RefusingChannel(channel);
        }

        @Override
        public ISocketChannel createClientChannel(SocketChannel channel) {
            throw new UnsupportedOperationException();
        }
    }

    private static boolean awaitLatch(CountDownLatch latch) {
        try {
            return latch.await(2 * TIMEOUT_SEC, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** Fails its handshake, once told to. */
    private class RefusingChannel implements ISocketChannel {
        private final SocketChannel channel;

        RefusingChannel(SocketChannel channel) {
            this.channel = channel;
        }

        @Override
        public boolean requiresHandshake() {
            return true;
        }

        @Override
        public boolean handshake() {
            handshakes.release();
            awaitLatch(refuse);
            return false;
        }

        @Override
        public boolean isPendingRead() {
            return false;
        }

        @Override
        public int read(ByteBuffer buffer) throws IOException {
            return channel.read(buffer);
        }

        @Override
        public int write(ByteBuffer buffer) throws IOException {
            return channel.write(buffer);
        }

        @Override
        public boolean isPendingWrite() {
            return false;
        }

        @Override
        public boolean completeWrite() {
            return true;
        }

        @Override
        public SocketChannel getSocketChannel() {
            return channel;
        }

        @Override
        public void close() throws IOException {
            channel.close();
        }
    }
}
