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
package org.apache.asterix.cloud.clients;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.asterix.cloud.clients.profiler.limiter.IRequestRateLimiter;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

public class RetiredClientsTest {

    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();

    @After
    public void tearDown() {
        executor.shutdownNow();
    }

    @Test
    public void aRetiredClientStaysOpenUntilTheDelayPasses() throws Exception {
        RetiredClients retired = new RetiredClients(200, TimeUnit.MILLISECONDS, executor);
        CountDownLatch closed = new CountDownLatch(1);
        long start = System.nanoTime();
        retired.retire("client", closed::countDown);
        Assert.assertEquals(1, retired.pendingCount());
        Assert.assertTrue(closed.await(10, TimeUnit.SECONDS));
        Assert.assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(200));
        Assert.assertEquals(0, retired.pendingCount());
    }

    @Test
    public void closeAllClosesEveryPendingClientOnce() throws Exception {
        RetiredClients retired = new RetiredClients(1, TimeUnit.HOURS, executor);
        AtomicInteger closes = new AtomicInteger();
        retired.retire("first", closes::incrementAndGet);
        retired.retire("second", closes::incrementAndGet);
        retired.closeAll();
        retired.closeAll();
        Assert.assertEquals(2, closes.get());
        Assert.assertEquals(0, retired.pendingCount());
    }

    @Test
    public void aFailingCloseIsContained() {
        RetiredClients retired = new RetiredClients(1, TimeUnit.HOURS, executor);
        AtomicInteger closes = new AtomicInteger();
        retired.retire("broken", () -> {
            throw new IllegalStateException("already closed");
        });
        retired.retire("healthy", closes::incrementAndGet);
        retired.closeAll();
        Assert.assertEquals(1, closes.get());
        Assert.assertEquals(0, retired.pendingCount());
    }

    @Test
    public void changingTheRateLimitsKeepsTheThrottleCounts() {
        TestLimiter limiter = new TestLimiter(1, 1);
        // the first request in a second takes the only token; the second waits, is throttled, then gets a refill
        limiter.readRequest();
        limiter.readRequest();
        long throttled = limiter.getReadThrottleCount();
        Assert.assertTrue(throttled > 0);
        limiter.setLimits(0, 0, 1);
        Assert.assertEquals(throttled, limiter.getReadThrottleCount());
        for (int i = 0; i < 100; i++) {
            limiter.readRequest();
            limiter.writeRequest();
        }
        Assert.assertEquals(throttled, limiter.getReadThrottleCount());
    }

    private static final class TestLimiter extends AbstractCloudRequestRateLimiter implements IRequestRateLimiter {
        private TestLimiter(int write, int read) {
            super(write, read, 1);
        }
    }
}
