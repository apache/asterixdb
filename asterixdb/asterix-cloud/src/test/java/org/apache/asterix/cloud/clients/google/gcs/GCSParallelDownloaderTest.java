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
package org.apache.asterix.cloud.clients.google.gcs;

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
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.asterix.cloud.clients.profiler.NoOpRequestProfilerLimiter;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.util.StorageUtil;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class GCSParallelDownloaderTest {

    private static final String KEY = "storage/partition_0/Default/dv/idx/0/idx/f0.dat";

    private FakeGcs server;
    private List<FileReference> files;

    @Before
    public void setUp() throws IOException {
        server = new FakeGcs();
        File dir = Files.createTempDirectory("gcs-download").toFile();
        files = List.of(new FileReference(new IODeviceHandle(dir, "."), KEY));
    }

    @After
    public void tearDown() throws IOException {
        server.close();
    }

    /**
     * A download that fails is reported, not returned as a success: the transfer manager's results used to be
     * ignored, so a missing object left an empty local file behind a successful call.
     */
    @Test(timeout = 120_000)
    public void failedDownloadIsReported() throws Exception {
        try (GCSParallelDownloader downloader = downloader("")) {
            downloader.downloadFiles(files);
            fail("a missing object was reported as downloaded");
        } catch (HyracksDataException e) {
            assertTrue(e.getMessage(), e.getMessage().contains(KEY));
        }
    }

    /**
     * A missing object is a client error: the retrying download fails at once instead of spending the budget.
     */
    @Test(timeout = 120_000)
    public void missingObjectIsNotRetried() throws Exception {
        long start = System.nanoTime();
        try (GCSParallelDownloader downloader = downloader("")) {
            downloader.downloadFilesWithRetry(files);
            fail("a missing object was reported as downloaded");
        } catch (HyracksDataException e) {
            long ms = (System.nanoTime() - start) / 1_000_000;
            assertTrue("requests " + server.requests.get(), server.requests.get() <= 3);
            assertTrue("took " + ms + " ms", ms < 10_000);
        }
    }

    /**
     * The transfer manager strips the prefix as a regular expression; a prefix is a path, so regex metacharacters in
     * it used to send the file under a directory named after the prefix, with the download reported as a success.
     */
    @Test(timeout = 120_000)
    public void prefixIsAPathNotAPattern() throws Exception {
        String prefix = "p+q/";
        byte[] content = KEY.getBytes(StandardCharsets.UTF_8);
        server.objects.put(prefix + KEY, content);
        try (GCSParallelDownloader downloader = downloader(prefix)) {
            downloader.downloadFiles(files);
        }
        assertArrayEquals(content, Files.readAllBytes(files.get(0).getFile().toPath()));
    }

    /**
     * A failed directory download names the local file the blob was meant for, on the directory's device: it used to
     * resolve the blob name, prefix included, as a path of its own.
     */
    @Test(timeout = 120_000)
    public void failedDirectoryDownloadNamesTheLocalFile() throws Exception {
        String prefix = "p+q/";
        // listed but not held, so its download fails with 404 Not Found
        server.listed.add(prefix + KEY);
        FileReference file = files.get(0);
        FileReference directory = new FileReference(file.getDeviceHandle(), "storage/partition_0");
        try (GCSParallelDownloader downloader = downloader(prefix)) {
            assertEquals(Set.of(file), downloader.downloadDirectories(List.of(directory)));
        }
    }

    /**
     * While a file is being downloaded, nothing is at its destination, so a node killed then leaves no partial file
     * there to be taken for a complete one. The file appears whole once its download completes.
     */
    @Test(timeout = 120_000)
    public void destinationNeverHoldsAPartialFile() throws Exception {
        FileReference file = files.get(0);
        FileReference directory = new FileReference(file.getDeviceHandle(), "storage/partition_0");
        byte[] content = KEY.getBytes(StandardCharsets.UTF_8);
        server.objects.put(KEY, content);
        server.listed.add(KEY);
        for (boolean wholeDirectory : new boolean[] { false, true }) {
            Files.deleteIfExists(file.getFile().toPath());
            server.halfSent = new CountDownLatch(1);
            server.release = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            try (GCSParallelDownloader downloader = downloader("")) {
                Thread caller = new Thread(() -> {
                    try {
                        if (wholeDirectory) {
                            downloader.downloadDirectoriesWithRetry(List.of(directory));
                        } else {
                            downloader.downloadFiles(files);
                        }
                    } catch (Throwable e) { // NOSONAR: reported by the test thread
                        failure.set(e);
                    }
                });
                caller.start();
                server.halfSent.await();
                // the client opens the file before it reads the response, and so has it open by now or shortly
                Thread.sleep(500);
                assertFalse("a download in progress is at its destination", file.getFile().exists());
                server.release.countDown();
                caller.join();
            }
            assertNull(failure.get());
            assertArrayEquals(content, Files.readAllBytes(file.getFile().toPath()));
        }
    }

    private GCSParallelDownloader downloader(String prefix) throws HyracksDataException {
        GCSClientConfig config = new GCSClientConfig("", "http://127.0.0.1:" + server.port(), true, 0,
                StorageUtil.getIntSizeInBytes(8, StorageUtil.StorageUnit.MEGABYTE), prefix);
        return new GCSParallelDownloader("bucket", null, config, NoOpRequestProfilerLimiter.INSTANCE);
    }

    /**
     * Serves the JSON API's object metadata and media GETs for the objects it holds, and 404 Not Found for any other,
     * and lists the names in {@link #listed}.
     */
    private static final class FakeGcs implements AutoCloseable {
        private final ServerSocket socket = new ServerSocket(0, 100);
        private final AtomicInteger requests = new AtomicInteger();
        private final Map<String, byte[]> objects = new ConcurrentHashMap<>();
        private final Set<String> listed = ConcurrentHashMap.newKeySet();
        // when set, send half of an object and the rest only once released
        private volatile CountDownLatch release;
        private volatile CountDownLatch halfSent;

        FakeGcs() throws IOException {
            Thread acceptor = new Thread(this::serve, "fake-gcs");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        int port() {
            return socket.getLocalPort();
        }

        private void serve() {
            while (!socket.isClosed()) {
                try (Socket connection = socket.accept()) {
                    BufferedReader in = new BufferedReader(
                            new InputStreamReader(connection.getInputStream(), StandardCharsets.UTF_8));
                    String requestLine = in.readLine();
                    String header;
                    do {
                        header = in.readLine();
                    } while (header != null && !header.isEmpty());
                    requests.incrementAndGet();
                    respond(requestLine, connection.getOutputStream());
                } catch (IOException e) {
                    if (socket.isClosed()) {
                        return;
                    }
                }
            }
        }

        private void respond(String requestLine, OutputStream out) throws IOException {
            String target = requestLine == null ? "" : requestLine.split(" ")[1];
            int query = target.indexOf('?');
            String path = query < 0 ? target : target.substring(0, query);
            if (path.endsWith("/o")) {
                StringBuilder items = new StringBuilder();
                for (String listedName : listed) {
                    items.append(items.length() == 0 ? "" : ",").append("{\"kind\":\"storage#object\",\"name\":\"")
                            .append(listedName).append("\",\"bucket\":\"bucket\",\"size\":\"")
                            .append(objects.getOrDefault(listedName, new byte[1]).length)
                            .append("\",\"generation\":\"1\"}");
                }
                write(out, "200 OK", "application/json",
                        ("{\"kind\":\"storage#objects\",\"items\":[" + items + "]}").getBytes(StandardCharsets.UTF_8));
                out.flush();
                return;
            }
            int name = path.indexOf("/o/");
            byte[] object =
                    name < 0 ? null : objects.get(URLDecoder.decode(path.substring(name + 3), StandardCharsets.UTF_8));
            if (object == null) {
                write(out, "404 Not Found", "application/json",
                        "{\"error\":{\"code\":404,\"message\":\"No such object\"}}".getBytes(StandardCharsets.UTF_8));
            } else if (query >= 0 && target.substring(query).contains("alt=media")) {
                if (release == null) {
                    write(out, "200 OK", "application/octet-stream", object);
                } else {
                    writeHalfThenHold(out, object);
                }
            } else {
                write(out, "200 OK", "application/json",
                        ("{\"kind\":\"storage#object\",\"bucket\":\"bucket\",\"size\":\"" + object.length
                                + "\",\"generation\":\"1\",\"metageneration\":\"1\"}")
                                        .getBytes(StandardCharsets.UTF_8));
            }
            out.flush();
        }

        private void writeHalfThenHold(OutputStream out, byte[] object) throws IOException {
            writeHeaders(out, "200 OK", "application/octet-stream", object);
            out.write(object, 0, object.length / 2);
            out.flush();
            halfSent.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                throw new InterruptedIOException();
            }
            out.write(object, object.length / 2, object.length - object.length / 2);
        }

        private static void write(OutputStream out, String status, String contentType, byte[] body) throws IOException {
            writeHeaders(out, status, contentType, body);
            out.write(body);
        }

        private static void writeHeaders(OutputStream out, String status, String contentType, byte[] body)
                throws IOException {
            out.write(("HTTP/1.1 " + status + "\r\nContent-Length: " + body.length + "\r\nContent-Type: " + contentType
                    + "\r\nx-goog-generation: 1\r\nx-goog-metageneration: 1\r\nConnection: close\r\n\r\n")
                            .getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
