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
package org.apache.asterix.cloud.clients.azure.blobstorage;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.asterix.cloud.CloudResettableInputStream;
import org.apache.asterix.cloud.IWriteBufferProvider;
import org.apache.asterix.cloud.WriteBufferProvider;
import org.apache.asterix.cloud.WriterSingleBufferProvider;
import org.apache.asterix.cloud.clients.ICloudGuardian;
import org.apache.asterix.cloud.clients.profiler.NoOpRequestProfilerLimiter;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.cloud.util.CloudRetryableRequestUtil;
import org.junit.Assert;
import org.junit.Test;

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.AccessTier;
import com.azure.storage.common.policy.RequestRetryOptions;
import com.azure.storage.common.policy.RetryPolicyType;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * A retried upload must store exactly the bytes written, whichever way the failed attempt went wrong: the request may
 * never have reached the service, may have been cut off part way through its body, or may have been stored with only
 * the reply lost. A retried block is staged again under a fresh id, so only the ids that were acknowledged may be
 * committed, and a commit whose reply was lost is refused on retry by its If-None-Match condition, so the writer has
 * to recognise the blob as its own commit without mistaking somebody else's blob for it.
 */
public class AzBlobStorageBufferedWriterRetryTest {
    private static final int BLOCK = 8;
    private static final int BUDGET = CloudRetryableRequestUtil.NUMBER_OF_RETRIES + 1;
    private static final int[] SIZES = { 0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 2 * BLOCK, 5 * BLOCK + 3 };
    private static final Fault[] FAILURES = { Fault.NOT_RECEIVED, Fault.CUT_OFF, Fault.REPLY_LOST };

    private enum Fault {
        NONE,
        /** fails before the service has read anything */
        NOT_RECEIVED,
        /** fails after the service has read half of the body, storing nothing */
        CUT_OFF,
        /** the service stores the request, then the reply is lost */
        REPLY_LOST
    }

    /** How the service refuses a commit conditional on If-None-Match: * once the blob exists. */
    private enum Refusal {
        ALREADY_EXISTS(409, "BlobAlreadyExists"),
        CONDITION_NOT_MET(412, "ConditionNotMet");

        private final int status;
        private final String code;

        Refusal(int status, String code) {
            this.status = status;
            this.code = code;
        }
    }

    @FunctionalInterface
    private interface Schedule {
        /**
         * @param block   for a staging, the 1-based index of the block among those the writer has had acknowledged
         * @param attempt 1 for the first attempt of this request
         */
        Fault fault(String op, String blob, int block, int attempt);
    }

    /** Every request of every shape of write fails once, in each way a request can fail, and is then retried. */
    @Test
    public void everyRequestFailingOnceStoresTheBytesWritten() throws Exception {
        for (Fault failure : FAILURES) {
            for (int size : SIZES) {
                for (int chunk : new int[] { 3, Integer.MAX_VALUE }) {
                    String blob = failure + "-" + size + "-" + chunk;
                    FakeBlobService service =
                            new FakeBlobService((op, b, block, attempt) -> attempt == 1 ? failure : Fault.NONE);
                    byte[] data = data(blob.hashCode(), size);

                    write(service, blob, data, chunk, new WriterSingleBufferProvider(BLOCK));

                    Assert.assertArrayEquals(blob, data, service.blob(blob));
                    Assert.assertTrue(blob + ": no request failed", service.faultsInjected() > 0);
                }
            }
        }
    }

    /** A middle block that only stages on the last attempt of its budget is committed once, in place. */
    @Test
    public void blockStagedOnItsLastAttemptIsCommittedOnce() throws Exception {
        String blob = "last-attempt";
        byte[] data = data(1, 5 * BLOCK);
        FakeBlobService service =
                new FakeBlobService((op, b, block, attempt) -> "stage".equals(op) && block == 3 && attempt < BUDGET
                        ? FAILURES[attempt % FAILURES.length] : Fault.NONE);

        write(service, blob, data, Integer.MAX_VALUE, new WriterSingleBufferProvider(BLOCK));

        Assert.assertEquals(BUDGET, service.requests("stage", blob, 3));
        Assert.assertArrayEquals(data, service.blob(blob));
    }

    /** A middle block that fails every attempt ends the write without creating the blob. */
    @Test
    public void blockFailingEveryAttemptCreatesNoBlob() {
        String blob = "never";
        FakeBlobService service = new FakeBlobService((op, b, block, attempt) -> "stage".equals(op) && block == 3
                ? FAILURES[attempt % FAILURES.length] : Fault.NONE);

        Assert.assertThrows(HyracksDataException.class, () -> write(service, blob, data(2, 5 * BLOCK),
                Integer.MAX_VALUE, new WriterSingleBufferProvider(BLOCK)));

        Assert.assertEquals(BUDGET, service.requests("stage", blob, 3));
        Assert.assertEquals("the later blocks are never staged", 0, service.requests("stage", blob, 4));
        Assert.assertEquals(0, service.requests("commit", blob, 0));
        Assert.assertNull(service.blob(blob));
    }

    /** A commit whose reply was lost is recognised as our own whichever refusal its retry gets. */
    @Test
    public void lostCommitReplyIsOursWhicheverRefusalItsRetryGets() throws Exception {
        for (Refusal refusal : Refusal.values()) {
            String blob = "lost-" + refusal;
            byte[] data = data(5, 3 * BLOCK);
            FakeBlobService service = new FakeBlobService(
                    (op, b, block, attempt) -> "commit".equals(op) && attempt == 1 ? Fault.REPLY_LOST : Fault.NONE,
                    refusal);

            write(service, blob, data, Integer.MAX_VALUE, new WriterSingleBufferProvider(BLOCK));

            Assert.assertEquals(refusal.toString(), 2, service.requests("commit", blob, 0));
            Assert.assertArrayEquals(refusal.toString(), data, service.blob(blob));
        }
    }

    /**
     * The If-None-Match refusal of a commit is only taken as our own lost reply when the committed blocks are ours: a
     * blob that another writer committed first is reported as a failure, and is left as that writer committed it.
     */
    @Test
    public void blobCommittedByAnotherWriterIsNotTakenForOurs() throws Exception {
        for (Refusal refusal : Refusal.values()) {
            String blob = "taken-" + refusal;
            byte[] theirs = data(3, 3 * BLOCK);
            FakeBlobService service = new FakeBlobService((op, b, block, attempt) -> Fault.NONE, refusal);
            write(service, blob, theirs, Integer.MAX_VALUE, new WriterSingleBufferProvider(BLOCK));

            Assert.assertThrows(refusal.toString(), HyracksDataException.class, () -> write(service, blob,
                    data(4, 3 * BLOCK), Integer.MAX_VALUE, new WriterSingleBufferProvider(BLOCK)));

            Assert.assertArrayEquals(refusal.toString(), theirs, service.blob(blob));
            Assert.assertEquals(refusal + ": a refusal that is not ours is a client error, and is not retried", 2,
                    service.requests("commit", blob, 0));
        }
    }

    /**
     * Writers sharing one buffer pool fail at random, all at once, and each must still store its own bytes: the same
     * writes with no failures are the oracle, and the inputs are checked against it too.
     */
    @Test
    public void concurrentWritersFailingAtOnceEachStoreTheirOwnBytes() throws Exception {
        int writers = 16;
        for (int round = 0; round < 5; round++) {
            long seed = 0x5EEDL + round;
            Map<String, byte[]> inputs = new LinkedHashMap<>();
            Random random = new Random(seed);
            for (int i = 0; i < writers; i++) {
                int size = i < SIZES.length ? SIZES[i] : random.nextInt(12 * BLOCK);
                inputs.put("w" + i, data(seed * 31 + i, size));
            }
            FakeBlobService clean = new FakeBlobService((op, blob, block, attempt) -> Fault.NONE);
            FakeBlobService faulty = new FakeBlobService((op, blob, block, attempt) -> {
                SplittableRandom r = new SplittableRandom(Objects.hash(seed, op, blob, block, attempt));
                return attempt <= 2 && r.nextInt(10) < 3 ? FAILURES[r.nextInt(FAILURES.length)] : Fault.NONE;
            });

            writeConcurrently(clean, inputs);
            writeConcurrently(faulty, inputs);

            for (Map.Entry<String, byte[]> input : inputs.entrySet()) {
                String blob = input.getKey();
                Assert.assertArrayEquals("round " + round + " " + blob, input.getValue(), clean.blob(blob));
                Assert.assertArrayEquals("round " + round + " " + blob, clean.blob(blob), faulty.blob(blob));
            }
            Assert.assertTrue("round " + round + " injected only " + faulty.faultsInjected() + " faults",
                    faulty.faultsInjected() >= writers / 2);
        }
    }

    private static void writeConcurrently(FakeBlobService service, Map<String, byte[]> inputs) throws Exception {
        // fewer buffers than writers, so buffers are recycled between writers while others are still retrying
        IWriteBufferProvider buffers = new WriteBufferProvider(4, BLOCK);
        ExecutorService pool = Executors.newFixedThreadPool(inputs.size());
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> writes = new ArrayList<>();
            int i = 0;
            for (Map.Entry<String, byte[]> input : inputs.entrySet()) {
                int chunk = 1 + i++ % (BLOCK + 3);
                writes.add(pool.submit(() -> {
                    start.await();
                    write(service, input.getKey(), input.getValue(), chunk, buffers);
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> write : writes) {
                write.get(5, TimeUnit.MINUTES);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    /** Writes as the external file writer does: in chunks, then finish, aborting if either fails. */
    private static void write(FakeBlobService service, String blob, byte[] data, int chunk,
            IWriteBufferProvider buffers) throws HyracksDataException {
        // a single SDK attempt, so every injected failure reaches CloudRetryableRequestUtil rather than the SDK's retry
        BlobContainerClient container =
                new BlobServiceClientBuilder().endpoint("http://127.0.0.1:1/account").httpClient(service)
                        .retryOptions(
                                new RequestRetryOptions(RetryPolicyType.FIXED, 1, (Integer) null, null, null, null))
                        .buildClient().getBlobContainerClient("container");
        AzBlobStorageBufferedWriter bufferedWriter =
                new AzBlobStorageBufferedWriter(container, NoOpRequestProfilerLimiter.INSTANCE,
                        ICloudGuardian.NoOpCloudGuardian.INSTANCE, "container", blob, AccessTier.HOT);
        CloudResettableInputStream writer = new CloudResettableInputStream(bufferedWriter, buffers);
        try {
            for (int off = 0; off < data.length; off += chunk) {
                writer.write(data, off, Math.min(chunk, data.length - off));
            }
            writer.finish();
        } catch (HyracksDataException | RuntimeException e) {
            writer.abort();
            throw e;
        }
    }

    private static byte[] data(long seed, int size) {
        byte[] data = new byte[size];
        new Random(seed).nextBytes(data);
        return data;
    }

    /**
     * Models the block blob behaviour the writer relies on: staged blocks are kept by id, a commit assembles the blob
     * from the ids it lists and rejects an id that was never staged, a commit conditional on If-None-Match: * is
     * refused once the blob exists, and the committed block list can be read back.
     */
    private static final class FakeBlobService implements HttpClient {
        private static final Pattern BLOB = Pattern.compile("/account/container/([^?]+)");
        private static final Pattern BLOCK_ID = Pattern.compile("[?&]blockid=([^&]+)");
        private static final Pattern LATEST = Pattern.compile("<Latest>([^<]+)</Latest>");

        private final Schedule schedule;
        private final Refusal refusal;
        private final Map<String, Blob> blobs = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> requests = new ConcurrentHashMap<>();
        private final AtomicInteger faults = new AtomicInteger();

        private FakeBlobService(Schedule schedule) {
            this(schedule, Refusal.ALREADY_EXISTS);
        }

        private FakeBlobService(Schedule schedule, Refusal refusal) {
            this.schedule = schedule;
            this.refusal = refusal;
        }

        private static final class Blob {
            private final Map<String, byte[]> staged = new HashMap<>();
            private int acknowledgedStages;
            private List<String> committedIds;
            private byte[] content;
        }

        @Override
        public Mono<HttpResponse> send(HttpRequest request) {
            Matcher name = BLOB.matcher(request.getUrl().getPath());
            Assert.assertTrue(request.getUrl().toString(), name.find());
            Blob blob = blobs.computeIfAbsent(name.group(1), n -> new Blob());
            String query = Objects.toString(request.getUrl().getQuery(), "");
            synchronized (blob) {
                if (query.contains("comp=blocklist")) {
                    return Mono.just(request.getHttpMethod() == HttpMethod.GET ? listCommitted(request, blob)
                            : commit(request, name.group(1), blob));
                }
                if (query.contains("comp=block")) {
                    return Mono.just(stage(request, name.group(1), blob));
                }
                if (request.getHttpMethod() == HttpMethod.PUT && query.isEmpty()) {
                    return Mono.just(put(request, name.group(1), blob));
                }
            }
            return Mono.just(new FakeResponse(request, 400, "UnexpectedRequest", null));
        }

        private HttpResponse stage(HttpRequest request, String name, Blob blob) {
            int block = blob.acknowledgedStages + 1;
            Fault fault = next("stage", name, block);
            HttpResponse failure = receive(request, fault);
            if (failure != null) {
                return failure;
            }
            Matcher id = BLOCK_ID.matcher(request.getUrl().getQuery());
            Assert.assertTrue(id.find());
            blob.staged.put(URLDecoder.decode(id.group(1), StandardCharsets.UTF_8), body(request));
            if (fault == Fault.REPLY_LOST) {
                return new FakeResponse(request, 503, "ServerBusy", null);
            }
            blob.acknowledgedStages++;
            return new FakeResponse(request, 201, null, null);
        }

        private HttpResponse commit(HttpRequest request, String name, Blob blob) {
            Fault fault = next("commit", name, 0);
            if (fault == Fault.NOT_RECEIVED || fault == Fault.CUT_OFF) {
                return new FakeResponse(request, 503, "ServerBusy", null);
            }
            if (blob.content != null && "*".equals(request.getHeaders().getValue(HttpHeaderName.IF_NONE_MATCH))) {
                return new FakeResponse(request, refusal.status, refusal.code, null);
            }
            List<String> ids = new ArrayList<>();
            ByteArrayOutputStream content = new ByteArrayOutputStream();
            Matcher latest = LATEST.matcher(new String(body(request), StandardCharsets.UTF_8));
            while (latest.find()) {
                byte[] block = blob.staged.get(latest.group(1));
                if (block == null) {
                    return new FakeResponse(request, 400, "InvalidBlockList", null);
                }
                ids.add(latest.group(1));
                content.writeBytes(block);
            }
            blob.committedIds = ids;
            blob.content = content.toByteArray();
            blob.staged.clear();
            return fault == Fault.REPLY_LOST ? new FakeResponse(request, 503, "ServerBusy", null)
                    : new FakeResponse(request, 201, null, null);
        }

        private HttpResponse put(HttpRequest request, String name, Blob blob) {
            Fault fault = next("put", name, 0);
            HttpResponse failure = receive(request, fault);
            if (failure != null) {
                return failure;
            }
            blob.content = body(request);
            blob.committedIds = List.of();
            return fault == Fault.REPLY_LOST ? new FakeResponse(request, 503, "ServerBusy", null)
                    : new FakeResponse(request, 201, null, null);
        }

        private static HttpResponse listCommitted(HttpRequest request, Blob blob) {
            StringBuilder xml =
                    new StringBuilder("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList><CommittedBlocks>");
            for (String id : blob.committedIds == null ? List.<String> of() : blob.committedIds) {
                xml.append("<Block><Name>").append(id).append("</Name><Size>0</Size></Block>");
            }
            xml.append("</CommittedBlocks><UncommittedBlocks /></BlockList>");
            return new FakeResponse(request, 200, null, xml.toString().getBytes(StandardCharsets.UTF_8));
        }

        /** Reads the body as far as the fault lets the service get, returning the failure reply if there is one. */
        private static HttpResponse receive(HttpRequest request, Fault fault) {
            if (fault == Fault.NOT_RECEIVED) {
                return new FakeResponse(request, 503, "ServerBusy", null);
            }
            if (fault == Fault.CUT_OFF) {
                long length = Long.parseLong(request.getHeaders().getValue(HttpHeaderName.CONTENT_LENGTH));
                try (InputStream stream = request.getBodyAsBinaryData().toStream()) {
                    stream.readNBytes((int) (length / 2));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                return new FakeResponse(request, 500, "InternalError", null);
            }
            return null;
        }

        private static byte[] body(HttpRequest request) {
            return request.getBodyAsBinaryData() == null ? new byte[0] : request.getBodyAsBinaryData().toBytes();
        }

        private Fault next(String op, String blob, int block) {
            int attempt =
                    requests.computeIfAbsent(op + "|" + blob + "|" + block, k -> new AtomicInteger()).incrementAndGet();
            Fault fault = schedule.fault(op, blob, block, attempt);
            if (fault != Fault.NONE) {
                faults.incrementAndGet();
            }
            return fault;
        }

        private int requests(String op, String blob, int block) {
            AtomicInteger count = requests.get(op + "|" + blob + "|" + block);
            return count == null ? 0 : count.get();
        }

        private byte[] blob(String name) {
            Blob blob = blobs.get(name);
            return blob == null ? null : blob.content;
        }

        private int faultsInjected() {
            return faults.get();
        }
    }

    private static final class FakeResponse extends HttpResponse {
        private final int status;
        private final HttpHeaders headers = new HttpHeaders();
        private final byte[] body;

        private FakeResponse(HttpRequest request, int status, String errorCode, byte[] body) {
            super(request);
            this.status = status;
            this.body = body;
            if (errorCode != null) {
                headers.set(HttpHeaderName.fromString("x-ms-error-code"), errorCode);
            }
            if (body != null) {
                headers.set(HttpHeaderName.CONTENT_TYPE, "application/xml");
                headers.set(HttpHeaderName.CONTENT_LENGTH, String.valueOf(body.length));
            }
        }

        @Override
        public int getStatusCode() {
            return status;
        }

        @Deprecated
        @Override
        public String getHeaderValue(String name) {
            return headers.getValue(HttpHeaderName.fromString(name));
        }

        @Override
        public HttpHeaders getHeaders() {
            return headers;
        }

        @Override
        public Flux<ByteBuffer> getBody() {
            return body == null ? Flux.empty() : Flux.just(ByteBuffer.wrap(body));
        }

        @Override
        public Mono<byte[]> getBodyAsByteArray() {
            return body == null ? Mono.empty() : Mono.just(body);
        }

        @Override
        public Mono<String> getBodyAsString() {
            return getBodyAsString(StandardCharsets.UTF_8);
        }

        @Override
        public Mono<String> getBodyAsString(Charset charset) {
            return body == null ? Mono.empty() : Mono.just(new String(body, charset));
        }
    }
}
