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
package org.apache.asterix.external.input.record.reader.gcs;

import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.zip.GZIPOutputStream;

import org.apache.asterix.common.storage.ObjectStoreTraffic;
import org.apache.asterix.external.input.filter.embedder.IExternalFilterValueEmbedder;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Drives {@link GCSInputStream} against a local fake of the GCS JSON API. The fake can hold a body back part way, to
 * show the reader returns bytes before the whole object has arrived, and can close the connection part way, to show
 * the read resumes from the next byte of the same object generation.
 */
public class GCSInputStreamTest {

    private static final String BUCKET = "bucket";
    private static final long GENERATION = 1234567;

    /** What the fake server receives. */
    private static final class Request {
        final String target;
        final String range;

        Request(String target, String range) {
            this.target = target;
            this.range = range;
        }

        boolean isMedia() {
            return target.contains("alt=media");
        }
    }

    /** How the fake server answers a media request. */
    private static final class Answer {
        long sendAtMost = Long.MAX_VALUE;
        long holdAfter = Long.MAX_VALUE;
        String contentEncoding;
    }

    private ServerSocket serverSocket;
    private final List<Request> requests = Collections.synchronizedList(new ArrayList<>());
    private final CountDownLatch release = new CountDownLatch(1);
    private volatile byte[] object;
    private volatile Function<Request, Answer> behaviour = r -> new Answer();
    private Map<String, String> configuration;

    @Before
    public void setUp() throws Exception {
        serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        Thread server = new Thread(this::serve, "fake-gcs");
        server.setDaemon(true);
        server.start();
        configuration = new HashMap<>();
        configuration.put("container", BUCKET);
        configuration.put("endpoint", "http://127.0.0.1:" + serverSocket.getLocalPort());
    }

    @After
    public void tearDown() throws Exception {
        release.countDown();
        serverSocket.close();
    }

    @Test
    public void readsAWholeObject() throws Exception {
        object = text(5_000_000, 1);
        long receivedBefore = ObjectStoreTraffic.EXTERNAL_STORAGE.getBytesReceived();

        Assert.assertArrayEquals(object, read("data/k.json"));
        Assert.assertEquals(1, mediaRequests().size());
        Assert.assertEquals("every byte read counts as received from external storage", object.length,
                ObjectStoreTraffic.EXTERNAL_STORAGE.getBytesReceived() - receivedBefore);
    }

    @Test
    public void returnsBytesBeforeTheWholeObjectHasArrived() throws Exception {
        // the server sends 3 MB and then waits: a reader that downloads the whole object before returning anything
        // (and so holds it whole in memory) never gets its first byte
        object = text(6_000_000, 2);
        behaviour = r -> {
            Answer a = new Answer();
            a.holdAfter = 3_000_000;
            return a;
        };
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (GCSInputStream in = open("data/k.json")) {
            byte[] first = new byte[1000];
            Future<Integer> firstRead = executor.submit(() -> in.read(first, 0, first.length));
            int n;
            try {
                n = firstRead.get(20, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                Assert.fail("no bytes returned while the rest of the object was still on its way");
                return;
            }
            Assert.assertTrue(n > 0);
            release.countDown();
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            out.write(first, 0, n);
            drain(in, out);
            Assert.assertArrayEquals(object, out.toByteArray());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void resumesADroppedConnectionFromTheNextByteOfTheSameGeneration() throws Exception {
        object = text(5_000_000, 3);
        behaviour = r -> {
            Answer a = new Answer();
            if (r.range == null || r.range.startsWith("bytes=0-")) {
                a.sendAtMost = 1_500_000;
            }
            return a;
        };

        Assert.assertArrayEquals(object, read("data/k.json"));
        List<Request> media = mediaRequests();
        Assert.assertEquals(2, media.size());
        Assert.assertNotNull("the resumed request must ask for a range", media.get(1).range);
        Assert.assertTrue(media.get(1).range, media.get(1).range.startsWith("bytes=1500000-"));
        for (Request r : media) {
            Assert.assertTrue("the read must be pinned to the object generation: " + r.target,
                    r.target.contains("generation=" + GENERATION));
        }
    }

    @Test
    public void resumesUnderTheGzipLayer() throws Exception {
        byte[] plain = text(3_000_000, 4);
        ByteArrayOutputStream gz = new ByteArrayOutputStream();
        try (GZIPOutputStream out = new GZIPOutputStream(gz)) {
            out.write(plain);
        }
        object = gz.toByteArray();
        behaviour = r -> {
            Answer a = new Answer();
            if (r.range == null || r.range.startsWith("bytes=0-")) {
                a.sendAtMost = object.length / 2;
            }
            return a;
        };

        Assert.assertArrayEquals(plain, read("data/k.json.gz"));
        Assert.assertEquals(2, mediaRequests().size());
    }

    @Test
    public void decompressesAnObjectStoredWithGzipContentEncoding() throws Exception {
        // e.g. uploaded with gsutil cp -Z: the name has no .gz, the stored bytes are gzip, and the object's
        // Content-Encoding says so; blob.getContent() used to return the decompressed text, and so must the stream,
        // including across a resume (the resume is a range of the stored, compressed bytes)
        byte[] plain = text(3_000_000, 6);
        ByteArrayOutputStream gz = new ByteArrayOutputStream();
        try (GZIPOutputStream out = new GZIPOutputStream(gz)) {
            out.write(plain);
        }
        object = gz.toByteArray();
        behaviour = r -> {
            Answer a = new Answer();
            a.contentEncoding = "gzip";
            if (r.range == null || r.range.startsWith("bytes=0-")) {
                a.sendAtMost = object.length / 2;
            }
            return a;
        };

        Assert.assertArrayEquals(plain, read("data/k.json"));
        Assert.assertEquals(2, mediaRequests().size());
    }

    @Test
    public void skipsAMissingObject() throws Exception {
        object = text(1000, 5);

        Assert.assertArrayEquals(new byte[0], read("missing.json"));
        Assert.assertEquals(0, mediaRequests().size());
    }

    private List<Request> mediaRequests() {
        List<Request> media = new ArrayList<>();
        synchronized (requests) {
            for (Request r : requests) {
                if (r.isMedia()) {
                    media.add(r);
                }
            }
        }
        return media;
    }

    private GCSInputStream open(String name) throws Exception {
        IExternalFilterValueEmbedder embedder =
                (IExternalFilterValueEmbedder) Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class<?>[] { IExternalFilterValueEmbedder.class },
                        (proxy, method, args) -> method.getReturnType() == boolean.class ? false : null);
        return new GCSInputStream(null, configuration, List.of(name), embedder);
    }

    private byte[] read(String name) throws Exception {
        try (GCSInputStream in = open(name)) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            drain(in, out);
            return out.toByteArray();
        }
    }

    private static void drain(GCSInputStream in, ByteArrayOutputStream out) throws IOException {
        byte[] buffer = new byte[32768];
        for (int n; (n = in.read(buffer, 0, buffer.length)) >= 0;) {
            out.write(buffer, 0, n);
        }
    }

    /** Text ending with a newline, so the reader adds none of its own at end of file. */
    private static byte[] text(int size, long seed) {
        Random random = new Random(seed);
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) {
            bytes[i] = (byte) (i % 100 == 99 ? '\n' : 'a' + random.nextInt(26));
        }
        bytes[size - 1] = '\n';
        return bytes;
    }

    private void serve() {
        while (!serverSocket.isClosed()) {
            try (Socket socket = serverSocket.accept()) {
                BufferedReader reader =
                        new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1));
                String line = reader.readLine();
                if (line == null) {
                    continue;
                }
                String target = line.split(" ")[1];
                String range = null;
                for (String header; (header = reader.readLine()) != null && !header.isEmpty();) {
                    if (header.toLowerCase(Locale.ROOT).startsWith("range:")) {
                        range = header.substring(6).trim();
                    }
                }
                Request request = new Request(target, range);
                requests.add(request);
                OutputStream out = new BufferedOutputStream(socket.getOutputStream(), 65536);
                if (!target.contains("/o/data%2Fk.json")) {
                    respond(out, 404, "application/json", "{\"error\":{\"code\":404,\"message\":\"Not Found\"}}");
                } else if (request.isMedia()) {
                    media(out, request, behaviour.apply(request));
                } else {
                    String name = target.contains("k.json.gz") ? "data/k.json.gz" : "data/k.json";
                    respond(out, 200, "application/json",
                            "{\"kind\":\"storage#object\",\"bucket\":\"" + BUCKET + "\",\"name\":\"" + name
                                    + "\",\"generation\":\"" + GENERATION + "\",\"metageneration\":\"1\",\"size\":\""
                                    + object.length + "\",\"contentType\":\"application/octet-stream\"}");
                }
            } catch (IOException e) {
                // the client went away or the socket was closed: keep serving until the test ends
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    private static void respond(OutputStream out, int status, String contentType, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        out.write(("HTTP/1.1 " + status + (status == 200 ? " OK" : " Not Found") + "\r\nContent-Type: " + contentType
                + "\r\nContent-Length: " + bytes.length + "\r\nConnection: close\r\n\r\n")
                        .getBytes(StandardCharsets.ISO_8859_1));
        out.write(bytes);
        out.flush();
    }

    private void media(OutputStream out, Request request, Answer answer) throws IOException, InterruptedException {
        byte[] body = object;
        long start = 0;
        long end = body.length - 1;
        boolean ranged = request.range != null;
        if (ranged) {
            String[] bounds = request.range.substring("bytes=".length()).split("-", -1);
            start = Long.parseLong(bounds[0]);
            if (!bounds[1].isEmpty()) {
                end = Math.min(end, Long.parseLong(bounds[1]));
            }
        }
        long length = end - start + 1;
        StringBuilder headers = new StringBuilder(ranged ? "HTTP/1.1 206 Partial Content\r\n" : "HTTP/1.1 200 OK\r\n");
        headers.append("Content-Type: application/octet-stream\r\nContent-Length: ").append(length)
                .append("\r\nx-goog-generation: ").append(GENERATION).append("\r\nConnection: close\r\n");
        if (answer.contentEncoding != null) {
            headers.append("Content-Encoding: ").append(answer.contentEncoding)
                    .append("\r\nx-goog-stored-content-encoding: ").append(answer.contentEncoding).append("\r\n");
        }
        if (ranged) {
            headers.append("Content-Range: bytes ").append(start).append('-').append(end).append('/')
                    .append(body.length).append("\r\n");
        }
        headers.append("\r\n");
        out.write(headers.toString().getBytes(StandardCharsets.ISO_8859_1));
        long toSend = Math.min(length, answer.sendAtMost);
        long first = Math.min(toSend, answer.holdAfter);
        out.write(body, (int) start, (int) first);
        out.flush();
        if (first < toSend) {
            release.await(60, TimeUnit.SECONDS);
            out.write(body, (int) (start + first), (int) (toSend - first));
            out.flush();
        }
        // closing the socket here, before Content-Length bytes were sent, is the dropped connection
    }
}
