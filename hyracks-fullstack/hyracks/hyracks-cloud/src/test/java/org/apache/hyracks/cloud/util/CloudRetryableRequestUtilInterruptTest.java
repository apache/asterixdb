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
package org.apache.hyracks.cloud.util;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.cloud.io.request.ICloudRequest;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

/**
 * An interrupted task must stop retrying promptly and must not lose its interrupt: a cancelled job interrupts its
 * tasks and relies on the interrupt to halt them, so a retry loop that slept through it, or swallowed it, would keep a
 * cancelled task issuing requests for the rest of its retry budget.
 */
public class CloudRetryableRequestUtilInterruptTest {
    private static final int BUDGET = CloudRetryableRequestUtil.NUMBER_OF_RETRIES + 1;

    @After
    public void clearInterrupt() {
        Thread.interrupted();
    }

    @Test
    public void failureOfAnInterruptedTaskIsNotRetried() {
        AtomicInteger attempts = new AtomicInteger();
        ICloudRequest request = () -> {
            attempts.incrementAndGet();
            Thread.currentThread().interrupt();
            throw new IOException("simulated failure");
        };

        Assert.assertThrows(HyracksDataException.class,
                () -> CloudRetryableRequestUtil.runWithNoRetryOnInterruption(request));

        Assert.assertEquals(1, attempts.get());
        Assert.assertTrue("the interrupt was lost", Thread.currentThread().isInterrupted());
    }

    /** The interrupt lands while the loop waits between attempts of a request that keeps failing. */
    @Test
    public void interruptBetweenAttemptsStopsTheRetries() {
        Thread caller = Thread.currentThread();
        AtomicInteger attempts = new AtomicInteger();
        ICloudRequest request = () -> {
            if (attempts.incrementAndGet() == 1) {
                Thread interrupter = new Thread(() -> {
                    try {
                        Thread.sleep(15);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    caller.interrupt();
                });
                interrupter.setDaemon(true);
                interrupter.start();
            }
            throw new IOException("simulated failure " + attempts.get());
        };

        Assert.assertThrows(HyracksDataException.class,
                () -> CloudRetryableRequestUtil.runWithNoRetryOnInterruption(request));

        Assert.assertTrue("retried through the interrupt: " + attempts.get() + " attempts", attempts.get() < BUDGET);
        Assert.assertTrue("the interrupt was lost", Thread.currentThread().isInterrupted());
    }

    /** {@link CloudRetryableRequestUtil#run} retries through an interrupt, then hands it back to the caller. */
    @Test
    public void runRetriesThroughAnInterruptAndRestoresIt() throws HyracksDataException {
        AtomicInteger attempts = new AtomicInteger();
        ICloudRequest request = () -> {
            if (attempts.incrementAndGet() == 1) {
                Thread.currentThread().interrupt();
                throw new IOException("simulated failure");
            }
        };

        CloudRetryableRequestUtil.run(request);

        Assert.assertEquals(2, attempts.get());
        Assert.assertTrue("the interrupt was not restored", Thread.currentThread().isInterrupted());
    }
}
