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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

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

import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

/**
 * A retried upload must store exactly the bytes written, whichever way the failed attempt went wrong: the request may
 * never have reached the service, may have been cut off part way through its body, or may have been stored with only
 * the reply lost. Each retry rewinds the write buffer and resends the same part under the same part number, which S3
 * overwrites, so none of these may leave a part twice, a part short, or an object at all when the write gave up.
 */
public class S3BufferedWriterRetryTest {
    private static final int PART = 8;
    private static final int BUDGET = CloudRetryableRequestUtil.NUMBER_OF_RETRIES + 1;
    private static final int[] SIZES = { 0, 1, PART - 1, PART, PART + 1, 2 * PART, 5 * PART + 3 };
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

    @FunctionalInterface
    private interface Schedule {
        /** @param attempt 1 for the first attempt of this request */
        Fault fault(String op, String key, int part, int attempt);
    }

    /** Every request of every shape of write fails once, in each way a request can fail, and is then retried. */
    @Test
    public void everyRequestFailingOnceStoresTheBytesWritten() throws Exception {
        for (Fault failure : FAILURES) {
            for (int size : SIZES) {
                for (int chunk : new int[] { 3, Integer.MAX_VALUE }) {
                    String key = failure + "/" + size + "/" + chunk;
                    FakeS3 s3 = new FakeS3((op, k, part, attempt) -> attempt == 1 ? failure : Fault.NONE);
                    byte[] data = data(key.hashCode(), size);

                    write(s3, key, data, chunk, new WriterSingleBufferProvider(PART));

                    Assert.assertArrayEquals(key, data, s3.object(key));
                    int lostCreates = failure == Fault.REPLY_LOST && s3.requests("create", key, 0) > 0 ? 1 : 0;
                    Assert.assertEquals(key + ": only a lost create reply may leave an upload behind", lostCreates,
                            s3.uploadsInProgress());
                    Assert.assertTrue(key + ": no request failed", s3.faultsInjected() > 0);
                }
            }
        }
    }

    /** A middle part that only succeeds on the last attempt of its budget is stored once, in place. */
    @Test
    public void partSucceedingOnItsLastAttemptIsStoredOnce() throws Exception {
        String key = "last-attempt";
        byte[] data = data(1, 5 * PART);
        FakeS3 s3 = new FakeS3((op, k, part, attempt) -> "part".equals(op) && part == 3 && attempt < BUDGET
                ? FAILURES[attempt % FAILURES.length] : Fault.NONE);

        write(s3, key, data, Integer.MAX_VALUE, new WriterSingleBufferProvider(PART));

        Assert.assertEquals(BUDGET, s3.requests("part", key, 3));
        Assert.assertArrayEquals(data, s3.object(key));
        Assert.assertEquals(0, s3.uploadsInProgress());
    }

    /** A middle part that fails every attempt ends the write with no object and no upload left in progress. */
    @Test
    public void partFailingEveryAttemptLeavesNothingBehind() {
        String key = "never";
        FakeS3 s3 = new FakeS3((op, k, part, attempt) -> "part".equals(op) && part == 3
                ? FAILURES[attempt % FAILURES.length] : Fault.NONE);

        Assert.assertThrows(HyracksDataException.class,
                () -> write(s3, key, data(2, 5 * PART), Integer.MAX_VALUE, new WriterSingleBufferProvider(PART)));

        Assert.assertEquals(BUDGET, s3.requests("part", key, 3));
        Assert.assertEquals("the later parts are never sent", 0, s3.requests("part", key, 4));
        Assert.assertEquals(0, s3.requests("complete", key, 0));
        Assert.assertNull(s3.object(key));
        Assert.assertEquals(0, s3.uploadsInProgress());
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
                int size = i < SIZES.length ? SIZES[i] : random.nextInt(12 * PART);
                inputs.put("w" + i, data(seed * 31 + i, size));
            }
            FakeS3 clean = new FakeS3((op, key, part, attempt) -> Fault.NONE);
            FakeS3 faulty = new FakeS3((op, key, part, attempt) -> {
                SplittableRandom r = new SplittableRandom(Objects.hash(seed, op, key, part, attempt));
                return attempt <= 2 && r.nextInt(10) < 3 ? FAILURES[r.nextInt(FAILURES.length)] : Fault.NONE;
            });

            writeConcurrently(clean, inputs);
            writeConcurrently(faulty, inputs);

            for (Map.Entry<String, byte[]> input : inputs.entrySet()) {
                String key = input.getKey();
                Assert.assertArrayEquals("round " + round + " " + key, input.getValue(), clean.object(key));
                Assert.assertArrayEquals("round " + round + " " + key, clean.object(key), faulty.object(key));
            }
            Assert.assertEquals(0, clean.uploadsInProgress());
            Assert.assertEquals("round " + round + ": only lost create replies may leave uploads behind",
                    faulty.lostCreateReplies(), faulty.uploadsInProgress());
            Assert.assertTrue("round " + round + " injected only " + faulty.faultsInjected() + " faults",
                    faulty.faultsInjected() >= writers / 2);
        }
    }

    private static void writeConcurrently(FakeS3 s3, Map<String, byte[]> inputs) throws Exception {
        // fewer buffers than writers, so buffers are recycled between writers while others are still retrying
        IWriteBufferProvider buffers = new WriteBufferProvider(4, PART);
        ExecutorService pool = Executors.newFixedThreadPool(inputs.size());
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> writes = new ArrayList<>();
            int i = 0;
            for (Map.Entry<String, byte[]> input : inputs.entrySet()) {
                int chunk = 1 + i++ % (PART + 3);
                writes.add(pool.submit(() -> {
                    start.await();
                    write(s3, input.getKey(), input.getValue(), chunk, buffers);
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
    private static void write(FakeS3 s3, String key, byte[] data, int chunk, IWriteBufferProvider buffers)
            throws HyracksDataException {
        S3BufferedWriter bufferedWriter = new S3BufferedWriter(() -> s3, NoOpRequestProfilerLimiter.INSTANCE,
                ICloudGuardian.NoOpCloudGuardian.INSTANCE, "bucket", key);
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
     * Models the S3 behaviour the writer relies on: a part number uploaded again replaces the
     * part, a complete assembles only the parts it lists and rejects one whose ETag does not match, a repeated complete
     * of a completed upload succeeds, and a create whose reply is lost leaves its upload in progress.
     */
    private static final class FakeS3 implements S3Client {
        private final Schedule schedule;
        private final Map<String, Upload> uploads = new ConcurrentHashMap<>();
        private final Map<String, byte[]> objects = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> requests = new ConcurrentHashMap<>();
        private final AtomicInteger uploadIds = new AtomicInteger();
        private final AtomicInteger faults = new AtomicInteger();
        private final AtomicInteger lostCreateReplies = new AtomicInteger();

        private FakeS3(Schedule schedule) {
            this.schedule = schedule;
        }

        private static final class Upload {
            private final String key;
            private final Map<Integer, byte[]> parts = new TreeMap<>();
            private boolean completed;

            private Upload(String key) {
                this.key = key;
            }
        }

        @Override
        public CreateMultipartUploadResponse createMultipartUpload(CreateMultipartUploadRequest request) {
            Fault fault = next("create", request.key(), 0);
            failIfNotReceived(fault);
            String uploadId = "upload-" + uploadIds.incrementAndGet();
            uploads.put(uploadId, new Upload(request.key()));
            if (fault == Fault.REPLY_LOST) {
                lostCreateReplies.incrementAndGet();
            }
            replyOrLose(fault);
            return CreateMultipartUploadResponse.builder().uploadId(uploadId).build();
        }

        @Override
        public UploadPartResponse uploadPart(UploadPartRequest request, RequestBody body) {
            Fault fault = next("part", request.key(), request.partNumber());
            byte[] bytes = receive(body, fault);
            Upload upload = uploads.get(request.uploadId());
            if (upload == null) {
                throw failure(404, "NoSuchUpload");
            }
            synchronized (upload) {
                upload.parts.put(request.partNumber(), bytes);
            }
            replyOrLose(fault);
            return UploadPartResponse.builder().eTag(etag(bytes)).build();
        }

        @Override
        public CompleteMultipartUploadResponse completeMultipartUpload(CompleteMultipartUploadRequest request) {
            Fault fault = next("complete", request.key(), 0);
            failIfNotReceived(fault);
            Upload upload = uploads.get(request.uploadId());
            if (upload == null) {
                throw failure(404, "NoSuchUpload");
            }
            synchronized (upload) {
                if (!upload.completed) {
                    ByteArrayOutputStream object = new ByteArrayOutputStream();
                    int previous = 0;
                    for (CompletedPart part : request.multipartUpload().parts()) {
                        byte[] bytes = upload.parts.get(part.partNumber());
                        if (part.partNumber() <= previous || bytes == null || !etag(bytes).equals(part.eTag())) {
                            throw failure(400, "InvalidPart");
                        }
                        previous = part.partNumber();
                        object.writeBytes(bytes);
                    }
                    objects.put(upload.key, object.toByteArray());
                    upload.completed = true;
                }
            }
            replyOrLose(fault);
            return CompleteMultipartUploadResponse.builder().build();
        }

        @Override
        public PutObjectResponse putObject(PutObjectRequest request, RequestBody body) {
            Fault fault = next("put", request.key(), 0);
            objects.put(request.key(), receive(body, fault));
            replyOrLose(fault);
            return PutObjectResponse.builder().build();
        }

        @Override
        public AbortMultipartUploadResponse abortMultipartUpload(AbortMultipartUploadRequest request) {
            uploads.remove(request.uploadId());
            return AbortMultipartUploadResponse.builder().build();
        }

        @Override
        public String serviceName() {
            return SERVICE_NAME;
        }

        @Override
        public void close() {
        }

        private Fault next(String op, String key, int part) {
            int attempt =
                    requests.computeIfAbsent(op + "|" + key + "|" + part, k -> new AtomicInteger()).incrementAndGet();
            Fault fault = schedule.fault(op, key, part, attempt);
            if (fault != Fault.NONE) {
                faults.incrementAndGet();
            }
            return fault;
        }

        /** Reads the body as the HTTP client would on one attempt, failing as the fault says. */
        private static byte[] receive(RequestBody body, Fault fault) {
            failIfNotReceived(fault);
            int length = Math.toIntExact(body.optionalContentLength().orElseThrow());
            try {
                InputStream stream = body.contentStreamProvider().newStream();
                if (fault == Fault.CUT_OFF) {
                    stream.readNBytes(length / 2);
                    throw failure(500, "InternalError");
                }
                byte[] bytes = stream.readNBytes(length);
                if (bytes.length != length) {
                    throw failure(400, "IncompleteBody");
                }
                return bytes;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        private static void failIfNotReceived(Fault fault) {
            if (fault == Fault.NOT_RECEIVED) {
                throw failure(503, "SlowDown");
            }
        }

        private static void replyOrLose(Fault fault) {
            if (fault == Fault.REPLY_LOST) {
                throw failure(503, "ServiceUnavailable");
            }
        }

        private static S3Exception failure(int status, String code) {
            return (S3Exception) S3Exception.builder().statusCode(status).message(code).build();
        }

        private static String etag(byte[] bytes) {
            return "\"" + Integer.toHexString(Arrays.hashCode(bytes)) + "-" + bytes.length + "\"";
        }

        private int requests(String op, String key, int part) {
            AtomicInteger count = requests.get(op + "|" + key + "|" + part);
            return count == null ? 0 : count.get();
        }

        private byte[] object(String key) {
            return objects.get(key);
        }

        private long uploadsInProgress() {
            return uploads.values().stream().filter(u -> !u.completed).count();
        }

        private int faultsInjected() {
            return faults.get();
        }

        private int lostCreateReplies() {
            return lostCreateReplies.get();
        }
    }
}
