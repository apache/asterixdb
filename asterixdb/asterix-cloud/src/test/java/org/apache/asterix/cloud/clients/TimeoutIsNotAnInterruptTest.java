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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.SocketTimeoutException;
import java.util.Collection;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.asterix.cloud.clients.azure.blobstorage.AzureParallelDownloader;
import org.apache.asterix.cloud.clients.azure.blobstorage.ReactiveExponentialRetryPolicy;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.api.util.ExceptionUtils;
import org.junit.After;
import org.junit.Test;

/**
 * Socket timeouts are {@link java.io.InterruptedIOException}s but not interrupts: the directory download and the
 * Azure retry policy must retry them, and neither they nor the Azure downloader may set the interrupt flag.
 */
public class TimeoutIsNotAnInterruptTest {

    private static final FileReference DIR =
            new FileReference(new IODeviceHandle(new File("/mnt/d0"), "."), "storage/partition_0"); // NOSONAR

    @After
    public void clearInterrupt() {
        Thread.interrupted();
    }

    @Test
    public void directoryDownloadRetriesATimeout() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        AbstractParallelDownloader downloader = new AbstractParallelDownloader() {
            @Override
            protected Set<FileReference> downloadDirectories(Collection<FileReference> toDownload)
                    throws SocketTimeoutException {
                if (attempts.incrementAndGet() == 1) {
                    throw new SocketTimeoutException("Read timed out");
                }
                return Collections.emptySet();
            }

            @Override
            protected String getPrefix() {
                return "";
            }

            @Override
            public void downloadFiles(Collection<FileReference> toDownload) {
                // not exercised
            }

            @Override
            public void close() {
                // nothing to release
            }
        };
        downloader.downloadDirectoriesWithRetry(Collections.singleton(DIR));
        assertEquals(2, attempts.get());
        assertFalse("a timeout must not set the interrupt flag", Thread.currentThread().isInterrupted());
    }

    @Test
    public void azureRetryPolicyRetriesATimeout() throws Exception {
        assertTrue(isRetryable(new SocketTimeoutException("Read timed out")));
        assertFalse("a timeout must not set the interrupt flag", Thread.currentThread().isInterrupted());
    }

    @Test
    public void azureRetryPolicyStopsOnARealInterrupt() throws Exception {
        assertFalse(isRetryable(new RuntimeException(new InterruptedException())));
        assertTrue("a real interrupt must be kept", Thread.currentThread().isInterrupted());
    }

    @Test
    public void azureDownloadFailsWithATimeout() throws Exception {
        SocketTimeoutException timeout = new SocketTimeoutException("Read timed out");
        assertSame(timeout, ExceptionUtils.getRootCause(azureDownloadFailure(timeout)));
        assertFalse("a timeout must not set the interrupt flag", Thread.currentThread().isInterrupted());
    }

    @Test
    public void azureDownloadKeepsARealInterrupt() throws Exception {
        InterruptedException interrupt = new InterruptedException();
        assertSame(interrupt, ExceptionUtils.getRootCause(azureDownloadFailure(interrupt)));
        assertTrue("a real interrupt must be kept", Thread.currentThread().isInterrupted());
    }

    /** What the Azure downloader reports when the download it blocks on fails with the given cause. */
    private static Throwable azureDownloadFailure(Exception cause) throws Exception {
        Method run =
                AzureParallelDownloader.class.getDeclaredMethod("runBlockingWithExceptionHandling", Runnable.class);
        run.setAccessible(true);
        Runnable download = () -> {
            throw new IllegalStateException(cause);
        };
        return assertThrows(InvocationTargetException.class, () -> run.invoke(null, download)).getCause();
    }

    private static boolean isRetryable(Throwable error) throws Exception {
        Method isRetryable = ReactiveExponentialRetryPolicy.class.getDeclaredMethod("isRetryable", Throwable.class);
        isRetryable.setAccessible(true);
        return (boolean) isRetryable.invoke(null, error);
    }
}
