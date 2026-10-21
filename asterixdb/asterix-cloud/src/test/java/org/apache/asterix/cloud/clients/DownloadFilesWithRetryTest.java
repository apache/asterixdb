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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.file.Files;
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
import org.apache.hyracks.util.IRetryPolicy;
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
     * Giving up deletes the destinations of the files that failed, whichever way it gives up, and leaves the files
     * that succeeded alone.
     */
    @Test
    public void givingUpDeletesTheFailedFilesDestinations() throws Exception {
        File dir = Files.createTempDirectory("give-up").toFile();
        IODeviceHandle device = new IODeviceHandle(dir, ".");
        FileReference failing = new FileReference(device, "storage/partition_0/failing");
        FileReference fine = new FileReference(device, "storage/partition_0/fine");
        IFilesDownloadAttempt partial = toDownload -> {
            for (FileReference file : toDownload) {
                Files.createDirectories(file.getFile().toPath().getParent());
                Files.write(file.getFile().toPath(), new byte[] { 1, 2, 3 });
            }
            return Map.of(failing, new NullPointerException("bug"));
        };
        try {
            AbstractParallelDownloader.downloadOnce(List.of(failing, fine), partial);
            fail("expected the download to fail");
        } catch (HyracksDataException e) {
            assertFalse("partial file left behind", failing.getFile().exists());
            assertTrue("a successful download was deleted", fine.getFile().exists());
        }
        try {
            AbstractParallelDownloader.retryFailedFiles(List.of(failing, fine), partial);
            fail("expected the download to fail");
        } catch (HyracksDataException e) {
            assertFalse("partial file left behind", failing.getFile().exists());
            assertTrue("a successful download was deleted", fine.getFile().exists());
        }
    }

    /**
     * An interrupt that arrives while the caller waits on its downloads cuts the attempt short: what it wrote may be
     * partial, so the destinations are deleted too, and the interrupt is kept.
     */
    @Test
    public void interruptedAttemptDeletesItsDestinations() throws Exception {
        File dir = Files.createTempDirectory("interrupted").toFile();
        FileReference partial = new FileReference(new IODeviceHandle(dir, "."), "storage/partition_0/partial");
        IFilesDownloadAttempt interrupted = toDownload -> {
            Files.createDirectories(partial.getFile().toPath().getParent());
            Files.write(partial.getFile().toPath(), new byte[] { 1, 2, 3 });
            throw new InterruptedException();
        };
        try {
            AbstractParallelDownloader.downloadOnce(List.of(partial), interrupted);
            fail("expected the download to fail");
        } catch (HyracksDataException e) {
            assertFalse("partial file left behind", partial.getFile().exists());
            assertTrue("the interrupt must be kept", Thread.interrupted());
        }
        try {
            AbstractParallelDownloader.retryFailedFiles(List.of(partial), interrupted);
            fail("expected the download to fail");
        } catch (HyracksDataException e) {
            assertFalse("partial file left behind", partial.getFile().exists());
            assertTrue("the interrupt must be kept", Thread.interrupted());
        }
    }

    /**
     * An interrupt during the backoff between attempts deletes only the files the next attempt would repeat: nothing
     * is in flight then, and the finished attempt's completed files are whole.
     */
    @Test
    public void interruptDuringBackoffKeepsCompletedFiles() throws Exception {
        File dir = Files.createTempDirectory("backoff").toFile();
        IODeviceHandle device = new IODeviceHandle(dir, ".");
        FileReference failing = new FileReference(device, "storage/partition_0/failing");
        FileReference fine = new FileReference(device, "storage/partition_0/fine");
        IFilesDownloadAttempt partial = toDownload -> {
            for (FileReference file : toDownload) {
                Files.createDirectories(file.getFile().toPath().getParent());
                Files.write(file.getFile().toPath(), new byte[] { 1, 2, 3 });
            }
            return Map.of(failing, new SocketTimeoutException("read timed out"));
        };
        IRetryPolicy interruptedBackoff = failure -> {
            throw new InterruptedException();
        };
        try {
            AbstractParallelDownloader.retryFailedFiles(List.of(failing, fine), partial, interruptedBackoff);
            fail("expected the download to fail");
        } catch (HyracksDataException e) {
            assertFalse("partial file left behind", failing.getFile().exists());
            assertTrue("a completed download was deleted", fine.getFile().exists());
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
