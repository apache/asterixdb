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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.asterix.cloud.clients.AbstractParallelDownloader.IFilesDownloadAttempt;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.junit.After;
import org.junit.Test;

import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * Which failures {@link AbstractParallelDownloader#retryFailedFiles} repeats, driven by a scripted attempt so
 * that every attempt is counted exactly.
 */
public class DownloadFilesWithRetryTest {

    private static final FileReference FILE =
            new FileReference(new IODeviceHandle(new File("/mnt/d0"), "."), "storage/partition_0/f"); // NOSONAR

    @After
    public void clearInterrupt() {
        Thread.interrupted();
    }

    /**
     * A socket timeout is an {@link java.io.InterruptedIOException}, but nothing interrupted the caller: it is a
     * transient fault like any other and must be retried.
     */
    @Test
    public void readTimeoutIsRetried() throws Exception {
        assertRetried(SdkClientException.create("Unable to execute HTTP request: Read timed out",
                new SocketTimeoutException("Read timed out")));
    }

    @Test
    public void unwrappedTimeoutIsRetried() throws Exception {
        assertRetried(new SocketTimeoutException("connect timed out"));
    }

    @Test
    public void interruptedDownloadIsNotRetried() {
        assertNotRetried(SdkClientException.create("aborted", new InterruptedException()));
    }

    @Test
    public void interruptedCallerIsNotRetried() {
        Thread.currentThread().interrupt();
        assertNotRetried(SdkClientException.create("Connection reset", new SocketException("reset")));
        assertTrue("the caller's interrupt must be kept", Thread.currentThread().isInterrupted());
    }

    /**
     * When the budget runs out, the cause of every failed file reaches the caller, not only one of them.
     */
    @Test
    public void exhaustedRetriesReportEveryFailedFile() {
        IODeviceHandle device = new IODeviceHandle(new File("/mnt/d0"), "."); // NOSONAR
        Map<FileReference, Throwable> failures = new HashMap<>();
        for (int i = 0; i < 3; i++) {
            failures.put(new FileReference(device, "storage/partition_0/f" + i), new SocketException("reset " + i));
        }
        try {
            AbstractParallelDownloader.retryFailedFiles(failures.keySet(), files -> failures);
            fail("expected the download to fail");
        } catch (HyracksDataException e) {
            Set<String> messages = new HashSet<>();
            for (Throwable t = e; t != null; t = t.getCause()) {
                messages.add(t.getMessage());
            }
            for (Throwable suppressed : e.getSuppressed()) {
                messages.add(suppressed.getMessage());
            }
            for (int i = 0; i < 3; i++) {
                assertTrue("missing the cause of file " + i + " in " + messages, messages.contains("reset " + i));
            }
        }
    }

    /**
     * Only I/O and cloud SDK failures are repeated, as in CloudRetryableRequestUtil; a bug or an Error is reported at
     * once instead of after the whole budget.
     */
    @Test
    public void programmingErrorIsNotRetried() {
        assertNotRetried(new NullPointerException("bug"));
    }

    @Test
    public void errorIsNotRetried() {
        assertNotRetried(new OutOfMemoryError("test"));
    }

    @Test
    public void failureNamesTheFailedFile() {
        try {
            AbstractParallelDownloader.retryFailedFiles(Collections.singleton(FILE),
                    files -> Map.of(FILE, new NullPointerException("bug")));
            fail("expected the download to fail");
        } catch (HyracksDataException e) {
            assertTrue(e.getMessage(), e.getMessage().contains(FILE.getRelativePath()));
            assertTrue(e.getMessage(), e.getMessage().contains("1 file(s)"));
        }
    }

    /**
     * A client error the SDK would not retry fails at once: waiting does not bring back a deleted object or accept a
     * refused credential.
     */
    @Test
    public void notFoundIsNotRetried() {
        assertNotRetried(S3Exception.builder().statusCode(404).message("NoSuchKey").build());
    }

    @Test
    public void forbiddenIsNotRetried() {
        assertNotRetried(SdkClientException.create("wrapped", S3Exception.builder().statusCode(403).build()));
    }

    @Test
    public void throttlingIsRetried() throws Exception {
        assertRetried(S3Exception.builder().statusCode(429).message("SlowDown").build());
    }

    @Test
    public void serverErrorIsRetried() throws Exception {
        assertRetried(S3Exception.builder().statusCode(503).message("ServiceUnavailable").build());
    }

    /**
     * The same file passed twice reaches an attempt once: an attempt keys its downloads by file, and a duplicate would
     * be started twice with only one of the two awaited.
     */
    @Test
    public void duplicateFilesReachAnAttemptOnce() throws Exception {
        List<Integer> sizes = new ArrayList<>();
        AbstractParallelDownloader.retryFailedFiles(Arrays.asList(FILE, FILE), files -> {
            sizes.add(files.size());
            return Collections.emptyMap();
        });
        AbstractParallelDownloader.downloadOnce(Arrays.asList(FILE, FILE), files -> {
            sizes.add(files.size());
            return Collections.emptyMap();
        });
        assertEquals(List.of(1, 1), sizes);
    }

    /**
     * An interrupt that arrives while the caller waits on its downloads, or during the backoff between attempts, ends
     * the download at once and is kept.
     */
    @Test
    public void interruptIsKept() {
        IFilesDownloadAttempt interrupted = toDownload -> {
            throw new InterruptedException();
        };
        IFilesDownloadAttempt failing = toDownload -> Map.of(FILE, new SocketTimeoutException("read timed out"));
        assertInterruptIsKept(() -> AbstractParallelDownloader.downloadOnce(List.of(FILE), interrupted));
        assertInterruptIsKept(() -> AbstractParallelDownloader.retryFailedFiles(List.of(FILE), interrupted));
        assertInterruptIsKept(() -> AbstractParallelDownloader.retryFailedFiles(List.of(FILE), failing, failure -> {
            throw new InterruptedException();
        }));
    }

    private interface Download {
        void run() throws HyracksDataException;
    }

    private static void assertInterruptIsKept(Download download) {
        try {
            download.run();
            fail("expected the download to fail");
        } catch (HyracksDataException e) {
            assertTrue("the interrupt must be kept", Thread.interrupted());
        }
    }

    private static void assertRetried(Throwable failure) throws HyracksDataException {
        AtomicInteger attempts = new AtomicInteger();
        AbstractParallelDownloader.retryFailedFiles(Collections.singleton(FILE),
                files -> attempts.incrementAndGet() == 1 ? Map.of(FILE, failure) : Collections.emptyMap());
        assertEquals(2, attempts.get());
    }

    private static void assertNotRetried(Throwable failure) {
        AtomicInteger attempts = new AtomicInteger();
        try {
            AbstractParallelDownloader.retryFailedFiles(Collections.singleton(FILE), files -> {
                attempts.incrementAndGet();
                return Map.of(FILE, failure);
            });
            fail("expected the download to fail");
        } catch (HyracksDataException e) {
            assertEquals(1, attempts.get());
        }
    }
}
