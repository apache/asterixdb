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

import java.net.SocketTimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.cloud.io.request.ICloudReturnableRequest;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

/**
 * A socket timeout is an {@link java.io.InterruptedIOException}, but nothing was interrupted: it must be retried with
 * the normal budget, and must not set the caller's interrupt flag. It used to be taken for a lost interrupt, which
 * set the flag and stopped retrying, and {@link CloudRetryableRequestUtil#run} then looped on it with no delay.
 */
public class CloudRetryableRequestUtilTimeoutTest {

    @After
    public void clearInterrupt() {
        Thread.interrupted();
    }

    @Test
    public void runRetriesATimeout() throws HyracksDataException {
        AtomicInteger attempts = new AtomicInteger();
        int result = CloudRetryableRequestUtil.run(timeoutOnce(attempts));
        Assert.assertEquals(42, result);
        Assert.assertEquals(2, attempts.get());
        Assert.assertFalse("a timeout must not set the interrupt flag", Thread.currentThread().isInterrupted());
    }

    @Test
    public void runWithNoRetryOnInterruptionRetriesATimeout() throws HyracksDataException {
        AtomicInteger attempts = new AtomicInteger();
        int result = CloudRetryableRequestUtil.runWithNoRetryOnInterruption(timeoutOnce(attempts));
        Assert.assertEquals(42, result);
        Assert.assertEquals(2, attempts.get());
        Assert.assertFalse("a timeout must not set the interrupt flag", Thread.currentThread().isInterrupted());
    }

    /**
     * A request that always times out ends after the retry budget instead of looping forever.
     */
    @Test(timeout = 180_000)
    public void persistentTimeoutEndsAfterTheBudget() {
        AtomicInteger attempts = new AtomicInteger();
        ICloudReturnableRequest<Integer> request = () -> {
            // run() rethrows an Error, so a loop that never ends fails here at once
            if (attempts.incrementAndGet() > CloudRetryableRequestUtil.NUMBER_OF_RETRIES + 1) {
                throw new AssertionError("still retrying after the whole budget");
            }
            throw new SocketTimeoutException("Read timed out");
        };
        Assert.assertThrows(HyracksDataException.class, () -> CloudRetryableRequestUtil.run(request));
        Assert.assertEquals(CloudRetryableRequestUtil.NUMBER_OF_RETRIES + 1, attempts.get());
        Assert.assertFalse("a timeout must not set the interrupt flag", Thread.currentThread().isInterrupted());
    }

    private static ICloudReturnableRequest<Integer> timeoutOnce(AtomicInteger attempts) {
        return () -> {
            if (attempts.incrementAndGet() == 1) {
                throw new SocketTimeoutException("Read timed out");
            }
            return 42;
        };
    }
}
