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
package org.apache.asterix.external.input.record.reader.aws;

import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.zip.GZIPOutputStream;

import org.apache.asterix.external.input.filter.embedder.IExternalFilterValueEmbedder;
import org.apache.asterix.external.util.aws.AwsUtils.CloseableAwsClients;
import org.apache.asterix.external.util.aws.s3.S3Utils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * Drives the S3 read path against a local fake S3 endpoint that can close the connection part way through a body,
 * the way an S3-compatible store (OCI in MB-76229) does on long transfers. A unit test, because no query can make
 * a real store drop a connection at a chosen byte.
 */
public class ResumableS3InputStreamTest {

    private static final String BUCKET = "bucket";
    private static final String ETAG = "\"etag-1\"";

    /** What the fake server receives. */
    private static final class Request {
        final String path;
        final String range;
        final String ifMatch;

        Request(String path, String range, String ifMatch) {
            this.path = path;
            this.range = range;
            this.ifMatch = ifMatch;
        }
    }

    /** What the fake server answers: a status, the body slice it announces, and how many of its bytes it sends. */
    private static final class Answer {
        int status = 200;
        String errorCode;
        boolean honourRange = true;
        long sendAtMost = Long.MAX_VALUE;
        String eTag = ETAG;
    }

    private ServerSocket serverSocket;
    private final List<Request> requests = Collections.synchronizedList(new ArrayList<>());
    private volatile byte[] object;
    private volatile Function<Request, Answer> behaviour;
    private CloseableAwsClients clients;
    private S3Client s3Client;
    private Map<String, String> configuration;

    @Before
    public void setUp() throws Exception {
        serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        Thread server = new Thread(this::serve, "fake-s3");
        server.setDaemon(true);
        server.start();
        configuration = new HashMap<>();
        configuration.put("container", BUCKET);
        configuration.put("serviceEndpoint", "http://127.0.0.1:" + serverSocket.getLocalPort());
        configuration.put("region", "us-east-1");
        configuration.put("accessKeyId", "AKIATEST");
        configuration.put("secretAccessKey", "test-secret");
        configuration.put("pathStyleAddressing", "true");
        configuration.put("checksumBehavior", "when_required");
        clients = S3Utils.buildClient(null, configuration);
        s3Client = (S3Client) clients.getConsumingClient();
    }

    @After
    public void tearDown() throws Exception {
        s3Client.close();
        serverSocket.close();
    }

    @Test
    public void resumesFromTheNextByteAfterADroppedBody() throws Exception {
        object = text(3_000_000, 1);
        behaviour = r -> r.range == null ? cutAfter(1_000_000) : new Answer();

        byte[] read = readAll(open("k.json"));

        Assert.assertArrayEquals(object, read);
        Assert.assertEquals(2, requests.size());
        Assert.assertEquals("bytes=1000000-", requests.get(1).range);
        Assert.assertEquals("resume must be pinned to the first ETag", ETAG, requests.get(1).ifMatch);
    }

    @Test
    public void keepsResumingWhileEachConnectionMakesProgress() throws Exception {
        // every connection is cut after 300,000 bytes: 9 drops, more than MAX_RESUMES_WITHOUT_PROGRESS in total,
        // but each one delivers new bytes, so the read must still complete
        object = text(3_000_000, 2);
        behaviour = r -> cutAfter(300_000);

        byte[] read = readAll(open("k.json"));

        Assert.assertArrayEquals(object, read);
        Assert.assertEquals(10, requests.size());
        Assert.assertTrue(9 > ResumableS3InputStream.MAX_RESUMES_WITHOUT_PROGRESS);
    }

    @Test
    public void givesUpAfterResumesThatDeliverNothing() throws Exception {
        object = text(2_000_000, 3);
        behaviour = r -> cutAfter(r.range == null ? 500_000 : 0);

        ResumableS3InputStream in = open("k.json");
        try {
            readAll(in);
            Assert.fail("expected the read to fail");
        } catch (IOException e) {
            Assert.assertTrue(e.getMessage(), e.getMessage().contains("Premature end of Content-Length"));
        }
        Assert.assertEquals(1 + ResumableS3InputStream.MAX_RESUMES_WITHOUT_PROGRESS, requests.size());
    }

    @Test
    public void failsInsteadOfMixingVersionsWhenTheObjectChanged() throws Exception {
        object = text(2_000_000, 4);
        behaviour = r -> {
            if (r.range == null) {
                return cutAfter(800_000);
            }
            Answer a = new Answer();
            a.status = ETAG.equals(r.ifMatch) ? 412 : 200;
            return a;
        };

        try {
            readAll(open("k.json"));
            Assert.fail("expected the read to fail");
        } catch (IOException e) {
            boolean preconditionFailed = false;
            for (Throwable s : e.getSuppressed()) {
                preconditionFailed |= s instanceof S3Exception && ((S3Exception) s).statusCode() == 412;
            }
            Assert.assertTrue("412 from the pinned resume expected among suppressed", preconditionFailed);
        }
        Assert.assertEquals("no retry after the object changed", 2, requests.size());
    }

    @Test
    public void failsFastWhenAResumeGetsAnErrorThatCannotPass() throws Exception {
        String[][] errors = { { "404", "NoSuchKey" }, { "403", "AccessDenied" }, { "400", "InvalidRequest" } };
        for (String[] error : errors) {
            requests.clear();
            object = text(2_000_000, 6);
            behaviour = r -> {
                if (r.range == null) {
                    return cutAfter(700_000);
                }
                Answer a = new Answer();
                a.status = Integer.parseInt(error[0]);
                a.errorCode = error[1];
                return a;
            };

            try {
                readAll(open("k.json"));
                Assert.fail("expected the read to fail on " + error[1]);
            } catch (IOException e) {
                boolean found = false;
                for (Throwable s : e.getSuppressed()) {
                    found |= s instanceof S3Exception && ((S3Exception) s).statusCode() == Integer.parseInt(error[0]);
                }
                Assert.assertTrue(error[1] + " from the resume expected among suppressed", found);
            }
            Assert.assertEquals("no further resume after " + error[1], 2, requests.size());
        }
    }

    @Test
    public void keepsResumingThroughServerErrors() throws Exception {
        object = text(2_000_000, 7);
        AtomicInteger resumes = new AtomicInteger();
        behaviour = r -> {
            if (r.range == null) {
                return cutAfter(900_000);
            }
            Answer a = new Answer();
            if (resumes.getAndIncrement() == 0) {
                a.status = 503;
                a.errorCode = "SlowDown";
            }
            return a;
        };

        Assert.assertArrayEquals(object, readAll(open("k.json")));
        Assert.assertEquals("bytes=900000-", requests.get(requests.size() - 1).range);
    }

    @Test
    public void availableIsZeroOnceTheCurrentStreamIsAborted() throws Exception {
        object = text(1_000_000, 8);
        behaviour = r -> new Answer();

        ResumableS3InputStream in = open("k.json");
        in.abort();
        Assert.assertEquals(0, in.available());
    }

    @Test
    public void skipsAlreadyReturnedBytesWhenTheServerIgnoresRange() throws Exception {
        object = text(2_000_000, 5);
        behaviour = r -> {
            if (r.range == null) {
                return cutAfter(1_234_567);
            }
            Answer a = new Answer();
            a.honourRange = false;
            return a;
        };

        Assert.assertArrayEquals(object, readAll(open("k.json")));
        Assert.assertEquals(2, requests.size());
    }

    @Test
    public void resumesAPrematureEndOfStreamWithoutException() throws Exception {
        // drives read() past the end of a short body directly (no HTTP client involved) to cover the EOF branch
        object = text(1_000_000, 6);
        behaviour = r -> new Answer();
        ResponseInputStream<GetObjectResponse> first = s3Client.getObject(request("k.json"));
        GetObjectResponse claimsMore = first.response().toBuilder().contentLength((long) object.length + 10).build();
        ResponseInputStream<GetObjectResponse> lying = new ResponseInputStream<>(claimsMore, first);
        ResumableS3InputStream in = new ResumableS3InputStream(s3Client, request("k.json"), lying, attempt -> 0);
        try {
            readAll(in);
            Assert.fail("expected the read to fail");
        } catch (IOException e) {
            Assert.assertTrue(e.getMessage(), e.getMessage().contains("Premature end of S3 object body"));
        }
        Assert.assertEquals("bytes=" + object.length + "-", requests.get(1).range);
    }

    @Test
    public void doesNotResumeAfterAbort() throws Exception {
        object = text(3_000_000, 7);
        behaviour = r -> new Answer();
        ResumableS3InputStream in = open("k.json");
        Assert.assertTrue(in.read(new byte[8192]) > 0);
        in.abort();
        try {
            readAll(in);
            Assert.fail("expected the read to fail after abort");
        } catch (Exception expected) {
            // aborted: the read fails, whichever layer reports it
        }
        Assert.assertEquals("an aborted stream must not be reopened", 1, requests.size());
    }

    @Test
    public void doesNotResumeWhenInterrupted() throws Exception {
        object = text(2_000_000, 8);
        behaviour = r -> cutAfter(r.range == null ? 1_000_000 : Long.MAX_VALUE);
        ResumableS3InputStream in = open("k.json");
        Thread.currentThread().interrupt();
        try {
            readAll(in);
            Assert.fail("expected the read to fail");
        } catch (Exception expected) {
            // not resumed: the SDK stops an interrupted read itself (AbortedException), and this stream never
            // reopens an object for an interrupted thread
        } finally {
            Thread.interrupted();
        }
        Assert.assertEquals(1, requests.size());
    }

    @Test
    public void awsS3InputStreamResumesADroppedJsonObject() throws Exception {
        object = text(3_000_000, 9);
        behaviour = r -> r.range == null ? cutAfter(2_000_000) : new Answer();

        Assert.assertArrayEquals(object, readThroughAwsS3InputStream("data/k.json"));
        Assert.assertEquals(2, requests.size());
        Assert.assertEquals("/" + BUCKET + "/data/k.json", requests.get(1).path);
    }

    @Test
    public void awsS3InputStreamResumesUnderTheGzipLayer() throws Exception {
        byte[] plain = text(3_000_000, 10);
        ByteArrayOutputStream gz = new ByteArrayOutputStream();
        try (GZIPOutputStream out = new GZIPOutputStream(gz)) {
            out.write(plain);
        }
        object = gz.toByteArray();
        behaviour = r -> r.range == null ? cutAfter(object.length / 2) : new Answer();

        Assert.assertArrayEquals(plain, readThroughAwsS3InputStream("data/k.json.gz"));
        Assert.assertEquals(2, requests.size());
    }

    private byte[] readThroughAwsS3InputStream(String key) throws Exception {
        IExternalFilterValueEmbedder embedder =
                (IExternalFilterValueEmbedder) Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class<?>[] { IExternalFilterValueEmbedder.class },
                        (proxy, method, args) -> method.getReturnType() == boolean.class ? false : null);
        try (AwsS3InputStream in = new AwsS3InputStream(null, configuration, List.of(key), embedder)) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buffer = new byte[32768];
            for (int n; (n = in.read(buffer, 0, buffer.length)) >= 0;) {
                out.write(buffer, 0, n);
            }
            return out.toByteArray();
        }
    }

    private ResumableS3InputStream open(String key) {
        GetObjectRequest request = request(key);
        return new ResumableS3InputStream(s3Client, request, s3Client.getObject(request), attempt -> 0);
    }

    private static GetObjectRequest request(String key) {
        return GetObjectRequest.builder().bucket(BUCKET).key(key).build();
    }

    private static Answer cutAfter(long bytes) {
        Answer a = new Answer();
        a.sendAtMost = bytes;
        return a;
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

    private static byte[] readAll(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        for (int n; (n = in.read(buffer)) >= 0;) {
            out.write(buffer, 0, n);
        }
        in.close();
        return out.toByteArray();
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
                String path = line.split(" ")[1];
                String range = null;
                String ifMatch = null;
                for (String header; (header = reader.readLine()) != null && !header.isEmpty();) {
                    String lower = header.toLowerCase(Locale.ROOT);
                    if (lower.startsWith("range:")) {
                        range = header.substring(6).trim();
                    } else if (lower.startsWith("if-match:")) {
                        ifMatch = header.substring(9).trim();
                    }
                }
                Request request = new Request(path, range, ifMatch);
                requests.add(request);
                answer(socket.getOutputStream(), request, behaviour.apply(request));
            } catch (IOException e) {
                // the client went away or the socket was closed: keep serving until the test ends
            }
        }
    }

    private void answer(OutputStream raw, Request request, Answer answer) throws IOException {
        byte[] body = object;
        OutputStream out = new BufferedOutputStream(raw, 65536);
        if (answer.status >= 400) {
            String code = answer.errorCode != null ? answer.errorCode : "PreconditionFailed";
            byte[] xml = ("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>" + code + "</Code><Message>" + code
                    + "</Message></Error>").getBytes(StandardCharsets.UTF_8);
            out.write(
                    ("HTTP/1.1 " + answer.status + " " + code + "\r\nContent-Type: application/xml\r\nContent-Length: "
                            + xml.length + "\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.ISO_8859_1));
            out.write(xml);
            out.flush();
            return;
        }
        long start = 0;
        long end = body.length - 1;
        boolean ranged = request.range != null && answer.honourRange;
        if (ranged) {
            String[] bounds = request.range.substring("bytes=".length()).split("-", -1);
            start = Long.parseLong(bounds[0]);
            if (!bounds[1].isEmpty()) {
                end = Math.min(end, Long.parseLong(bounds[1]));
            }
        }
        long length = end - start + 1;
        StringBuilder headers = new StringBuilder(ranged ? "HTTP/1.1 206 Partial Content\r\n" : "HTTP/1.1 200 OK\r\n");
        headers.append("Content-Type: application/octet-stream\r\nContent-Length: ").append(length).append("\r\nETag: ")
                .append(answer.eTag).append("\r\nConnection: close\r\n");
        if (ranged) {
            headers.append("Content-Range: bytes ").append(start).append('-').append(end).append('/')
                    .append(body.length).append("\r\n");
        }
        headers.append("\r\n");
        out.write(headers.toString().getBytes(StandardCharsets.ISO_8859_1));
        out.write(body, (int) start, (int) Math.min(length, answer.sendAtMost));
        out.flush();
        // closing the socket here, before Content-Length bytes were sent, is the dropped connection
    }
}
