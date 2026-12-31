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
package org.apache.asterix.cloud.clients.aws.s3;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Stream;

import org.apache.asterix.cloud.UncachedFileReference;
import org.apache.asterix.cloud.clients.AbstractParallelDownloader;
import org.apache.asterix.cloud.clients.aws.s3.S3ClientConfig.S3ParallelDownloaderClientType;
import org.apache.asterix.cloud.clients.profiler.NoOpRequestProfilerLimiter;
import org.apache.asterix.cloud.lazy.ParallelCacher;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.util.StorageUtil;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import software.amazon.awssdk.core.exception.SdkClientException;

/**
 * Downloading a batch of files must survive a transient storage fault. The SDK's own retries are not enough: they draw
 * on a retry quota shared by every request of the client, so when many files fail at once the quota runs out and most
 * of them get a single attempt. A brief network fault while a node bootstraps hundreds of metadata files therefore
 * failed the whole download.
 */
public class S3DownloadFilesRetryTest {

    private static final int FILES = 300;

    private FakeS3 server;
    private File dir;

    @Before
    public void setUp() throws IOException {
        dir = Files.createTempDirectory("s3-download-retry").toFile();
    }

    @After
    public void tearDown() throws IOException {
        if (server != null) {
            server.close();
        }
    }

    /**
     * Twice as many failures as there are files: one retry per file from the SDK cannot absorb them, since its quota
     * allows about a hundred retries in all.
     */
    @Test
    public void asyncDownloaderSurvivesFaultAcrossManyFiles() throws Exception {
        assertSurvivesFaultAcrossManyFiles(S3ParallelDownloaderClientType.ASYNC);
    }

    @Test
    public void crtDownloaderSurvivesFaultAcrossManyFiles() throws Exception {
        assertSurvivesFaultAcrossManyFiles(S3ParallelDownloaderClientType.CRT);
    }

    @Test
    public void syncDownloaderSurvivesFaultAcrossManyFiles() throws Exception {
        assertSurvivesFaultAcrossManyFiles(S3ParallelDownloaderClientType.SYNC);
    }

    /**
     * A file failing more often than the SDK retries it is downloaded on a later attempt, and the files that
     * succeeded are not downloaded again.
     */
    @Test
    public void asyncDownloaderRepeatsOnlyTheFailedFile() throws Exception {
        assertRepeatsOnlyTheFailedFile(S3ParallelDownloaderClientType.ASYNC);
    }

    @Test
    public void syncDownloaderRepeatsOnlyTheFailedFile() throws Exception {
        assertRepeatsOnlyTheFailedFile(S3ParallelDownloaderClientType.SYNC);
    }

    /**
     * The cacher downloads while holding its lock, on the query path, so it makes a single attempt: a fault there
     * must not keep every other cacher caller on the node waiting through the retry budget.
     */
    @Test
    public void cacherDownloadMakesOneAttempt() throws Exception {
        String key = "storage/partition_0/Default/dv/idx/0/idx/f0.dat";
        // more failures than the SDK's own attempts, so only a retry of ours could get past them
        AtomicInteger failuresLeft = new AtomicInteger(8);
        server = new FakeS3(k -> k.equals(key) && failuresLeft.getAndDecrement() > 0);
        UncachedFileReference file = new UncachedFileReference(new IODeviceHandle(dir, "."), key, key.length());
        try (AbstractParallelDownloader downloader = downloader(S3ParallelDownloaderClientType.ASYNC)) {
            ParallelCacher cacher = new ParallelCacher(downloader, new ArrayList<>(List.of(file)), false);
            cacher.downloadDataFiles(file);
            fail("expected the download to fail after one attempt");
        } catch (HyracksDataException e) {
            assertTrue("requests " + server.requests(key), server.requests(key) <= 4);
        }
    }

    @Test
    public void syncDownloadFilesMakesOneAttempt() throws Exception {
        String failingKey = "storage/partition_0/obj0.dat";
        AtomicInteger failuresLeft = new AtomicInteger(8);
        server = new FakeS3(key -> key.endsWith(failingKey) && failuresLeft.getAndDecrement() > 0);
        try (AbstractParallelDownloader downloader = downloader(S3ParallelDownloaderClientType.SYNC)) {
            downloader.downloadFiles(files(1));
            fail("expected the download to fail after one attempt");
        } catch (HyracksDataException e) {
            assertTrue("requests " + server.requests(failingKey), server.requests(failingKey) <= 4);
        }
    }

    /**
     * An interrupted caller leaves nothing behind: the downloads still in flight are cancelled, so their connections
     * close instead of waiting out the read timeout, and nothing writes to a destination after the call returned.
     */
    @Test
    public void interruptCancelsInFlightDownloads() throws Exception {
        server = new FakeS3(key -> false, key -> true);
        List<FileReference> files = files(3);
        try (AbstractParallelDownloader downloader = downloader(S3ParallelDownloaderClientType.ASYNC)) {
            Thread caller = new Thread(() -> {
                try {
                    downloader.downloadFiles(files);
                } catch (HyracksDataException e) {
                    // expected: the call is interrupted
                }
            });
            caller.start();
            awaitTrue(() -> server.stalledConnections() == 3);
            caller.interrupt();
            caller.join(5000);
            assertTrue("the interrupted call did not return", !caller.isAlive());
            awaitTrue(() -> server.openStalledConnections() == 0);
            assertEquals("connections left open after the interrupt", 0, server.openStalledConnections());
        }
    }

    private interface Condition {
        boolean holds() throws IOException;
    }

    private static void awaitTrue(Condition condition) throws IOException, InterruptedException {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (!condition.holds() && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
    }

    /**
     * Closing the SYNC downloader shuts its thread pool down, so a process that creates and closes downloaders does
     * not accumulate idle pool threads.
     */
    @Test
    public void syncCloseTerminatesItsPool() throws Exception {
        server = new FakeS3(key -> false);
        // by identity, not by name: the threads of the pool this replaced were unnamed
        Set<Thread> before = new HashSet<>(Thread.getAllStackTraces().keySet());
        AbstractParallelDownloader downloader = downloader(S3ParallelDownloaderClientType.SYNC);
        downloader.downloadFiles(files(20));
        Set<Thread> started = newThreads(before);
        assertFalse("no threads started by the download", started.isEmpty());
        downloader.close();
        started.retainAll(newThreads(before));
        assertTrue("threads started by the download still alive after close: " + started,
                started.stream().noneMatch(S3DownloadFilesRetryTest::isPoolThread));
        assertTrue("pool still running after close", syncPool(downloader).isTerminated());
    }

    private static Set<Thread> newThreads(Set<Thread> before) {
        Set<Thread> now = new HashSet<>(Thread.getAllStackTraces().keySet());
        now.removeAll(before);
        now.removeIf(t -> !t.isAlive());
        return now;
    }

    /**
     * A thread of an executor's worker pool: one parked in, or running, ThreadPoolExecutor's worker loop. The SDK's
     * own long-lived threads (connection reapers, schedulers) are not pool workers of a downloader and are excluded.
     */
    private static boolean isPoolThread(Thread thread) {
        for (StackTraceElement frame : thread.getStackTrace()) {
            if (frame.getClassName().equals("java.util.concurrent.ThreadPoolExecutor")
                    && frame.getMethodName().equals("runWorker")) {
                return !thread.getName().contains("sdk-") && !thread.getName().contains("reaper");
            }
        }
        return false;
    }

    /**
     * The pool's threads are daemon threads: a downloader that is never closed must not keep its process from
     * exiting, as a non-daemon idle thread does for 60 s.
     */
    @Test
    public void syncPoolThreadsAreDaemon() throws Exception {
        server = new FakeS3(key -> false);
        try (AbstractParallelDownloader downloader = downloader(S3ParallelDownloaderClientType.SYNC)) {
            assertTrue(syncPool(downloader).submit(() -> Thread.currentThread().isDaemon()).get());
        }
    }

    /**
     * A download blocked waiting for a response ignores the interrupt and ends only at the client's read timeout, so
     * close() must not wait for it: it returns within its bound, and the blocked thread is a daemon thread that cannot
     * hold the process open.
     */
    @Test
    public void syncCloseIsBoundedDuringAStalledDownload() throws Exception {
        server = new FakeS3(key -> false, key -> true);
        AbstractParallelDownloader downloader = downloader(S3ParallelDownloaderClientType.SYNC);
        Thread caller = new Thread(() -> {
            try {
                downloader.downloadFiles(files(3));
            } catch (HyracksDataException e) {
                // expected once the stalled reads time out
            }
        });
        caller.setDaemon(true);
        caller.start();
        awaitTrue(() -> server.stalledConnections() == 3);
        long start = System.nanoTime();
        downloader.close();
        long closeMs = (System.nanoTime() - start) / 1_000_000;
        assertTrue("close took " + closeMs + " ms", closeMs < 5000);
        assertTrue("a blocked downloader thread is not a daemon thread", Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.isAlive() && t.getName().endsWith(":s3-sync-downloader")).allMatch(Thread::isDaemon));
    }

    /**
     * A download that reaches a closed SYNC downloader fails in the downloader's own terms, not with the pool's raw
     * RejectedExecutionException.
     */
    @Test
    public void syncDownloadAfterCloseIsReportedAsAFailure() throws Exception {
        server = new FakeS3(key -> false);
        AbstractParallelDownloader downloader = downloader(S3ParallelDownloaderClientType.SYNC);
        downloader.close();
        try {
            downloader.downloadFiles(files(3));
            fail("expected the download to fail");
        } catch (HyracksDataException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("closed"));
        }
        // a closed downloader stays closed: the retrying download fails at once instead of spending the budget
        long start = System.nanoTime();
        try {
            downloader.downloadFilesWithRetry(files(3));
            fail("expected the download to fail");
        } catch (HyracksDataException e) {
            long ms = (System.nanoTime() - start) / 1_000_000;
            assertTrue(e.getMessage(), e.getMessage().contains("closed"));
            assertTrue("took " + ms + " ms", ms < 2000);
        }
    }

    /**
     * close() shutting the pool down while a SYNC directory download is between its listing and its downloads fails
     * that download at once, rather than repeating the closed pool's refusal for the whole retry budget.
     */
    @Test
    public void syncDirectoryDownloadOnAClosedPoolFailsAtOnce() throws Exception {
        server = new FakeS3(key -> false);
        server.list("storage/partition_0/obj0.dat", "storage/partition_0/obj1.dat");
        AbstractParallelDownloader downloader = downloader(S3ParallelDownloaderClientType.SYNC);
        try {
            // the pool alone, as close() shuts it down before it closes the client, so the listing still succeeds
            syncPool(downloader).shutdownNow();
            try {
                downloader.downloadDirectoriesWithRetry(
                        Collections.singletonList(new FileReference(device(), "storage/partition_0")));
                fail("expected the download to fail");
            } catch (IllegalStateException e) {
                assertTrue(e.getMessage(), e.getMessage().contains("closed"));
            }
            // one listing: the download was not repeated
            assertEquals(1, server.requests("?list-type=2"));
        } finally {
            downloader.close();
        }
    }

    /**
     * A SYNC download that fails part way through its body deletes what it wrote itself. A directory download has no
     * other cleanup, so the truncated file used to stay behind.
     */
    @Test
    public void syncFailedDirectoryDownloadLeavesNoPartialFile() throws Exception {
        server = new FakeS3(key -> false);
        server.list("storage/partition_0/obj0.dat");
        server.truncate = key -> true;
        FileReference file = files(1).get(0);
        try (S3SyncDownloader downloader = (S3SyncDownloader) downloader(S3ParallelDownloaderClientType.SYNC)) {
            Set<FileReference> failed = downloader
                    .downloadDirectories(Collections.singletonList(new FileReference(device(), "storage/partition_0")));
            assertEquals(Collections.singleton(file), failed);
        }
        assertFalse("partial file left behind", file.getFile().exists());
    }

    /**
     * A SYNC download that fails before it opens its destination leaves the destination alone. It may fail only after
     * another caller has completed that file: the download a caller gave up on when interrupted carries on, and fails
     * once its response arrives, so it used to delete the completed copy.
     */
    @Test
    public void syncDownloadFailingBeforeItOpensTheFileLeavesItAlone() throws Exception {
        server = new FakeS3(key -> true);
        server.list("storage/partition_0/obj0.dat");
        FileReference file = files(1).get(0);
        byte[] completed = FakeS3.body("storage/partition_0/obj0.dat");
        Files.createDirectories(file.getFile().toPath().getParent());
        Files.write(file.getFile().toPath(), completed);
        try (S3SyncDownloader downloader = (S3SyncDownloader) downloader(S3ParallelDownloaderClientType.SYNC)) {
            downloader
                    .downloadDirectories(Collections.singletonList(new FileReference(device(), "storage/partition_0")));
            fail("expected the download to fail");
        } catch (ExecutionException e) {
            assertTrue(String.valueOf(e.getCause()), e.getCause() instanceof SdkClientException);
        }
        assertTrue("a completed file was deleted", file.getFile().exists());
        assertArrayEquals(completed, Files.readAllBytes(file.getFile().toPath()));
    }

    private static ExecutorService syncPool(AbstractParallelDownloader downloader) throws Exception {
        Field pool = S3SyncDownloader.class.getDeclaredField("executorService");
        pool.setAccessible(true);
        return (ExecutorService) pool.get(downloader);
    }

    /**
     * A download that fails for good leaves no local file behind: a partial body used to stay at the destination
     * (truncated on ASYNC and SYNC, empty on CRT), where it could later be taken for a complete copy.
     */
    @Test
    public void asyncFailedDownloadLeavesNoPartialFile() throws Exception {
        assertNoPartialFile(S3ParallelDownloaderClientType.ASYNC, true);
    }

    @Test
    public void syncFailedDownloadLeavesNoPartialFile() throws Exception {
        assertNoPartialFile(S3ParallelDownloaderClientType.SYNC, true);
    }

    @Test
    public void crtFailedDownloadLeavesNoEmptyFile() throws Exception {
        assertNoPartialFile(S3ParallelDownloaderClientType.CRT, false);
    }

    private void assertNoPartialFile(S3ParallelDownloaderClientType type, boolean truncate) throws Exception {
        server = new FakeS3(key -> !truncate);
        server.truncate = key -> truncate;
        List<FileReference> files = files(1);
        try (AbstractParallelDownloader downloader = downloader(type)) {
            downloader.downloadFiles(files);
            fail("expected the download to fail");
        } catch (HyracksDataException e) {
            File destination = files.get(0).getFile();
            assertTrue("a failed download left " + destination.length() + " bytes at " + destination,
                    !destination.exists());
        }
    }

    /**
     * A local directory that cannot be created fails the call before any download starts: one started earlier in the
     * batch used to keep writing to its destination after the call had returned.
     */
    @Test
    public void asyncLocalFailureStartsNoDownload() throws Exception {
        assertLocalFailureStartsNoDownload(S3ParallelDownloaderClientType.ASYNC);
    }

    @Test
    public void syncLocalFailureStartsNoDownload() throws Exception {
        assertLocalFailureStartsNoDownload(S3ParallelDownloaderClientType.SYNC);
    }

    private void assertLocalFailureStartsNoDownload(S3ParallelDownloaderClientType type) throws Exception {
        server = new FakeS3(key -> false);
        FileReference first = files(1).get(0);
        Files.createDirectories(new File(dir, "storage").toPath());
        Files.createFile(new File(dir, "storage/not-a-directory").toPath());
        FileReference blocked = new FileReference(new IODeviceHandle(dir, "."), "storage/not-a-directory/obj.dat");
        try (AbstractParallelDownloader downloader = downloader(type)) {
            for (boolean withRetry : new boolean[] { false, true }) {
                try {
                    if (withRetry) {
                        downloader.downloadFilesWithRetry(List.of(first, blocked));
                    } else {
                        downloader.downloadFiles(List.of(first, blocked));
                    }
                    fail("expected the download to fail");
                } catch (HyracksDataException e) {
                    // a download already started would reach the server well within this
                    Thread.sleep(500);
                    assertEquals("requests for " + first.getRelativePath(), 0,
                            server.requests(first.getRelativePath()));
                    assertFalse("a download outlived the call", first.getFile().exists());
                }
            }
        }
    }

    /**
     * While a file is being downloaded, nothing is at its destination, so a node killed then leaves no partial file
     * there to be taken for a complete one. The file appears whole once its download completes.
     */
    @Test
    public void asyncDestinationNeverHoldsAPartialFile() throws Exception {
        assertDestinationNeverHoldsAPartialFile(S3ParallelDownloaderClientType.ASYNC);
    }

    @Test
    public void crtDestinationNeverHoldsAPartialFile() throws Exception {
        assertDestinationNeverHoldsAPartialFile(S3ParallelDownloaderClientType.CRT);
    }

    @Test
    public void syncDestinationNeverHoldsAPartialFile() throws Exception {
        assertDestinationNeverHoldsAPartialFile(S3ParallelDownloaderClientType.SYNC);
    }

    private void assertDestinationNeverHoldsAPartialFile(S3ParallelDownloaderClientType type) throws Exception {
        for (boolean directory : new boolean[] { false, true }) {
            dir = Files.createTempDirectory("s3-download-staged").toFile();
            server = new FakeS3(key -> false);
            server.list("storage/partition_0/obj0.dat");
            server.release = new CountDownLatch(1);
            FileReference file = files(1).get(0);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            try (AbstractParallelDownloader downloader = downloader(type)) {
                Thread caller = new Thread(() -> {
                    try {
                        if (directory) {
                            downloader.downloadDirectoriesWithRetry(
                                    List.of(new FileReference(device(), "storage/partition_0")));
                        } else {
                            downloader.downloadFiles(List.of(file));
                        }
                    } catch (Throwable e) { // NOSONAR: reported by the test thread
                        failure.set(e);
                    }
                });
                caller.start();
                assertTrue("no download started", server.halfSent.await(30, TimeUnit.SECONDS));
                awaitTrue(() -> stagedBytes() > 0);
                assertFalse("a download in progress is at its destination", file.getFile().exists());
                server.release.countDown();
                caller.join(30_000);
            }
            assertNull(failure.get());
            assertDownloaded(file);
            assertEquals("left in the staging directory", 0, stagedBytes());
            server.close();
        }
    }

    /**
     * A download that fails leaves the file already at the destination as it was, instead of truncating it.
     */
    @Test
    public void failedDownloadLeavesAnExistingFileAlone() throws Exception {
        for (S3ParallelDownloaderClientType type : S3ParallelDownloaderClientType.values()) {
            server = new FakeS3(key -> false);
            server.truncate = key -> true;
            FileReference file = files(1).get(0);
            byte[] existing = { 1, 2, 3 };
            Files.createDirectories(file.getFile().toPath().getParent());
            Files.write(file.getFile().toPath(), existing);
            try (AbstractParallelDownloader downloader = downloader(type)) {
                downloader.downloadFiles(List.of(file));
                fail("expected the download to fail");
            } catch (HyracksDataException e) {
                assertArrayEquals(type.name(), existing, Files.readAllBytes(file.getFile().toPath()));
                assertEquals(type + " left in the staging directory", 0, stagedBytes());
            }
            server.close();
        }
    }

    private long stagedBytes() throws IOException {
        Path staging = new File(dir, ".downloads").toPath();
        if (!Files.exists(staging)) {
            return 0;
        }
        try (Stream<Path> paths = Files.walk(staging)) {
            return paths.mapToLong(path -> path.toFile().isFile() ? path.toFile().length() : 0).sum();
        }
    }

    @Test
    public void persistentFailureIsReported() throws Exception {
        server = new FakeS3(key -> true);
        List<FileReference> files = files(1);
        try (AbstractParallelDownloader downloader = downloader(S3ParallelDownloaderClientType.ASYNC)) {
            downloader.downloadFilesWithRetry(files);
            fail("expected the download to fail");
        } catch (HyracksDataException e) {
            // the reset reaches the client as "Connection reset" or as a closed channel depending on the platform,
            // so check for the SDK failure itself rather than its wording
            assertTrue("unexpected failure " + e, hasCause(e, SdkClientException.class));
        }
    }

    private static boolean hasCause(Throwable e, Class<? extends Throwable> type) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable t = e; t != null && seen.add(t); t = t.getCause()) {
            if (type.isInstance(t)) {
                return true;
            }
        }
        return false;
    }

    private void assertSurvivesFaultAcrossManyFiles(S3ParallelDownloaderClientType type) throws Exception {
        AtomicInteger failuresLeft = new AtomicInteger(2 * FILES);
        server = new FakeS3(key -> failuresLeft.getAndDecrement() > 0);
        List<FileReference> files = files(FILES);
        try (AbstractParallelDownloader downloader = downloader(type)) {
            downloader.downloadFilesWithRetry(files);
        }
        for (FileReference file : files) {
            assertDownloaded(file);
        }
    }

    private void assertRepeatsOnlyTheFailedFile(S3ParallelDownloaderClientType type) throws Exception {
        String failingKey = "storage/partition_0/obj0.dat";
        // the SDK makes up to four attempts at a request, so eight failures outlast two of them
        AtomicInteger failuresLeft = new AtomicInteger(8);
        server = new FakeS3(key -> key.endsWith(failingKey) && failuresLeft.getAndDecrement() > 0);
        List<FileReference> files = files(10);
        try (AbstractParallelDownloader downloader = downloader(type)) {
            downloader.downloadFilesWithRetry(files);
        }
        for (FileReference file : files) {
            assertDownloaded(file);
            int expected = file.getRelativePath().equals(failingKey) ? 9 : 1;
            assertEquals("requests for " + file.getRelativePath(), expected, server.requests(file.getRelativePath()));
        }
    }

    private void assertDownloaded(FileReference file) throws IOException {
        assertEquals(new String(FakeS3.body(file.getRelativePath()), StandardCharsets.UTF_8),
                new String(Files.readAllBytes(file.getFile().toPath()), StandardCharsets.UTF_8));
    }

    private List<FileReference> files(int count) {
        IODeviceHandle device = device();
        List<FileReference> files = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            files.add(new FileReference(device, "storage/partition_0/obj" + i + ".dat"));
        }
        return files;
    }

    private IODeviceHandle device() {
        return new IODeviceHandle(dir, ".");
    }

    private AbstractParallelDownloader downloader(S3ParallelDownloaderClientType type) throws Exception {
        S3ClientConfig config =
                new S3ClientConfig("us-west-2", "http://127.0.0.1:" + server.port(), "", true, Collections.emptyList(),
                        0, StorageUtil.getIntSizeInBytes(8, StorageUtil.StorageUnit.MEGABYTE), type, false);
        // the fake server serves path-style requests only, and the short constructor leaves this off
        Field forcePathStyle = S3ClientConfig.class.getDeclaredField("forcePathStyle");
        forcePathStyle.setAccessible(true);
        forcePathStyle.setBoolean(config, true);
        return type == S3ParallelDownloaderClientType.SYNC
                ? new S3SyncDownloader("bucket", null, config, NoOpRequestProfilerLimiter.INSTANCE)
                : new S3ParallelDownloader("bucket", null, config, NoOpRequestProfilerLimiter.INSTANCE);
    }

    /**
     * Serves every GET with a body equal to the object key, or resets the connection when told to fail it, and
     * answers a ListObjectsV2 request with the keys given to {@link #list}.
     */
    private static final class FakeS3 implements AutoCloseable {
        private static final String BUCKET_PATH = "/bucket/";
        private final ServerSocket socket;
        private final Predicate<String> fail;
        private final Predicate<String> stall;
        private final Map<String, AtomicInteger> requests = new ConcurrentHashMap<>();
        private final List<Socket> stalled = new CopyOnWriteArrayList<>();
        private final List<String> listing = new CopyOnWriteArrayList<>();
        // send the headers with the full Content-Length, then half the body, then reset
        volatile Predicate<String> truncate = key -> false;
        // when set, send half of a body and the rest only once released
        volatile CountDownLatch release;
        private final CountDownLatch halfSent = new CountDownLatch(1);

        FakeS3(Predicate<String> fail) throws IOException {
            this(fail, key -> false);
        }

        /**
         * @param fail  reset the connection of a request for this key
         * @param stall read the request for this key and never answer it, keeping the connection open
         */
        FakeS3(Predicate<String> fail, Predicate<String> stall) throws IOException {
            this.fail = fail;
            this.stall = stall;
            socket = new ServerSocket(0, 1000);
            Thread acceptor = new Thread(this::serve, "fake-s3");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        /**
         * Adds keys to the listing. A list request is counted under the key {@code ?list-type=2}.
         */
        void list(String... keys) {
            listing.addAll(Arrays.asList(keys));
        }

        int port() {
            return socket.getLocalPort();
        }

        int requests(String key) {
            AtomicInteger count = requests.get(key);
            return count == null ? 0 : count.get();
        }

        /**
         * The object's content: the key, repeated so that half of it is a meaningful partial file.
         */
        static byte[] body(String key) {
            return key.repeat(64).getBytes(StandardCharsets.UTF_8);
        }

        int stalledConnections() {
            return stalled.size();
        }

        /**
         * The stalled connections the client has not closed yet.
         */
        int openStalledConnections() throws IOException {
            int open = 0;
            for (Socket connection : stalled) {
                if (connection.isClosed()) {
                    continue;
                }
                connection.setSoTimeout(50);
                try {
                    if (connection.getInputStream().read() != -1) {
                        open++;
                    } else {
                        connection.close();
                    }
                } catch (SocketTimeoutException e) {
                    open++;
                } catch (IOException e) {
                    connection.close();
                }
            }
            return open;
        }

        private void serve() {
            while (!socket.isClosed()) {
                Socket connection = null;
                try {
                    connection = socket.accept();
                    BufferedReader in = new BufferedReader(
                            new InputStreamReader(connection.getInputStream(), StandardCharsets.UTF_8));
                    String requestLine = in.readLine();
                    String header;
                    do {
                        header = in.readLine();
                    } while (header != null && !header.isEmpty());
                    if (requestLine == null) {
                        continue;
                    }
                    String path = requestLine.split(" ")[1];
                    if (path.contains("list-type=2")) {
                        requests.computeIfAbsent("?list-type=2", k -> new AtomicInteger()).incrementAndGet();
                        byte[] list = listResponse().getBytes(StandardCharsets.UTF_8);
                        respond(connection, "application/xml", list, list.length);
                        continue;
                    }
                    String key = path.startsWith(BUCKET_PATH) ? path.substring(BUCKET_PATH.length()) : path;
                    requests.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
                    if (stall.test(key)) {
                        stalled.add(connection);
                        connection = null;
                        continue;
                    }
                    if (fail.test(key)) {
                        // linger 0 closes with a reset, the way an interrupted connection reaches the client
                        connection.setSoLinger(true, 0);
                        continue;
                    }
                    byte[] body = body(key);
                    if (truncate.test(key) && !requestLine.startsWith("HEAD ")) {
                        respond(connection, "application/octet-stream", body, body.length / 2);
                        connection.setSoLinger(true, 0);
                        continue;
                    }
                    if (release != null && !requestLine.startsWith("HEAD ")) {
                        respond(connection, "application/octet-stream", body, body.length / 2);
                        halfSent.countDown();
                        release.await();
                        connection.getOutputStream().write(body, body.length / 2, body.length - body.length / 2);
                        connection.getOutputStream().flush();
                        continue;
                    }
                    respond(connection, "application/octet-stream", body,
                            requestLine.startsWith("HEAD ") ? 0 : body.length);
                } catch (InterruptedException e) {
                    return;
                } catch (IOException e) {
                    if (socket.isClosed()) {
                        return;
                    }
                } finally {
                    closeQuietly(connection);
                }
            }
        }

        /**
         * Sends the headers for the whole body, then its first {@code sent} bytes.
         */
        private static void respond(Socket connection, String contentType, byte[] body, int sent) throws IOException {
            OutputStream out = connection.getOutputStream();
            out.write(("HTTP/1.1 200 OK\r\nContent-Length: " + body.length + "\r\nETag: \"etag\"\r\n" + "Content-Type: "
                    + contentType + "\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.UTF_8));
            out.write(body, 0, sent);
            out.flush();
        }

        private String listResponse() {
            StringBuilder xml = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                    + "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>bucket</Name>"
                    + "<KeyCount>" + listing.size() + "</KeyCount><MaxKeys>1000</MaxKeys>"
                    + "<IsTruncated>false</IsTruncated>");
            for (String key : listing) {
                xml.append("<Contents><Key>").append(key).append("</Key><Size>").append(body(key).length)
                        .append("</Size></Contents>");
            }
            return xml.append("</ListBucketResult>").toString();
        }

        private static void closeQuietly(Socket connection) {
            if (connection != null) {
                try {
                    connection.close();
                } catch (IOException e) {
                    // nothing to do: the connection is being discarded
                }
            }
        }

        @Override
        public void close() throws IOException {
            socket.close();
            for (Socket connection : stalled) {
                closeQuietly(connection);
            }
        }
    }
}
