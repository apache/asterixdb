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
package org.apache.asterix.external.util.google;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.net.SocketTimeoutException;
import java.util.List;
import java.util.concurrent.CancellationException;

import org.junit.After;
import org.junit.Test;

import com.google.api.gax.retrying.ResultRetryAlgorithm;
import com.google.cloud.storage.StorageException;

/**
 * A socket timeout is an {@link java.io.InterruptedIOException}, but nothing interrupted the caller: the GCS retry
 * strategy must retry it like any other transient fault, and must not interrupt the calling thread.
 */
public class GCSRetryStrategyInterruptTest {

    private static final List<ResultRetryAlgorithm<?>> HANDLERS =
            List.of(GCSConstants.DEFAULT_NO_RETRY_ON_THREAD_INTERRUPT_STRATEGY.getIdempotentHandler(),
                    GCSConstants.DEFAULT_NO_RETRY_ON_THREAD_INTERRUPT_STRATEGY.getNonidempotentHandler());

    @After
    public void clearInterrupt() {
        Thread.interrupted();
    }

    @Test
    public void readTimeoutIsNotAnInterrupt() {
        for (ResultRetryAlgorithm<?> handler : HANDLERS) {
            shouldRetry(handler,
                    new StorageException(0, "Read timed out", new SocketTimeoutException("Read timed out")));
            assertFalse("a timeout interrupted the caller", Thread.currentThread().isInterrupted());
        }
    }

    @Test
    public void readTimeoutIsRetriedWhenIdempotent() {
        assertTrue(shouldRetry(HANDLERS.get(0),
                new StorageException(0, "Read timed out", new SocketTimeoutException("Read timed out"))));
    }

    @Test
    public void interruptAbortsTheRequest() {
        for (ResultRetryAlgorithm<?> handler : HANDLERS) {
            try {
                shouldRetry(handler, new StorageException(0, "interrupted", new InterruptedException()));
                fail("expected the request to be aborted");
            } catch (CancellationException e) {
                assertTrue("the interrupt must be kept", Thread.interrupted());
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static boolean shouldRetry(ResultRetryAlgorithm<?> handler, Throwable failure) {
        return ((ResultRetryAlgorithm<Object>) handler).shouldRetry(failure, null);
    }
}
