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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.apache.asterix.cloud.clients.profiler.NoOpRequestProfilerLimiter;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.util.StorageUtil;
import org.junit.Before;
import org.junit.Test;

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.common.policy.RequestRetryOptions;
import com.azure.storage.common.policy.RetryPolicyType;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * The client downloads a blob in blocks and writes them in whatever order they arrive, so a download cut short can leave
 * a file of the blob's full length with a hole in it, which its size does not give away.
 */
public class AzureParallelDownloaderTest {
    private static final String KEY = "storage/partition_0/Default/dv/idx/0/idx/f0.dat";
    // the client's default download block is 4 MB: three blocks
    private static final int BLOB_SIZE = 12 * 1024 * 1024;

    private final byte[] content = new byte[BLOB_SIZE];
    private File dir;
    private FileReference file;

    @Before
    public void setUp() throws IOException {
        new Random(1).nextBytes(content);
        dir = Files.createTempDirectory("azure-download").toFile();
        file = new FileReference(new IODeviceHandle(dir, "."), KEY);
    }

    /**
     * While a file is being downloaded, nothing is at its destination, so a node killed then leaves no file with a
     * hole there. The file appears whole once its download completes.
     */
    @Test(timeout = 120_000)
    public void fileDestinationNeverHoldsAHole() throws Exception {
        assertDestinationNeverHoldsAHole(downloader -> downloader.downloadFiles(List.of(file)));
    }

    @Test(timeout = 120_000)
    public void directoryDestinationNeverHoldsAHole() throws Exception {
        FileReference directory = new FileReference(file.getDeviceHandle(), "storage/partition_0");
        assertDestinationNeverHoldsAHole(downloader -> downloader.downloadDirectoriesWithRetry(List.of(directory)));
    }

    /**
     * An interrupted download leaves the file already at the destination as it was.
     */
    @Test(timeout = 120_000)
    public void interruptedDownloadLeavesAnExistingFileAlone() throws Exception {
        byte[] existing = { 1, 2, 3 };
        Files.createDirectories(file.getFile().toPath().getParent());
        Files.write(file.getFile().toPath(), existing);
        FakeBlobService service = new FakeBlobService();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread caller = start(service, downloader -> downloader.downloadFiles(List.of(file)), failure);
        awaitLastBlockStaged();
        caller.interrupt();
        caller.join();
        assertTrue("expected the download to fail", failure.get() instanceof HyracksDataException);
        assertArrayEquals(existing, Files.readAllBytes(file.getFile().toPath()));
        assertNull("left in the staging directory", stagedFile());
    }

    private interface Download {
        void run(AzureParallelDownloader downloader) throws HyracksDataException;
    }

    private void assertDestinationNeverHoldsAHole(Download download) throws Exception {
        FakeBlobService service = new FakeBlobService();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread caller = start(service, download, failure);
        awaitLastBlockStaged();
        assertFalse("a download in progress is at its destination", file.getFile().exists());
        service.releaseMiddleBlock.complete(null);
        caller.join();
        assertNull(failure.get());
        assertArrayEquals(content, Files.readAllBytes(file.getFile().toPath()));
        assertNull("left in the staging directory", stagedFile());
    }

    private Thread start(FakeBlobService service, Download download, AtomicReference<Throwable> failure)
            throws InterruptedException {
        AzBlobStorageClientConfig config = new AzBlobStorageClientConfig("http://127.0.0.1:1/account", "", 0,
                "container", StorageUtil.getIntSizeInBytes(8, StorageUtil.StorageUnit.MEGABYTE));
        AzureParallelDownloader downloader =
                new AzureParallelDownloader(null,
                        new BlobServiceClientBuilder().endpoint("http://127.0.0.1:1/account").httpClient(service)
                                .retryOptions(new RequestRetryOptions(RetryPolicyType.FIXED, 1, (Integer) null, null,
                                        null, null))
                                .buildAsyncClient().getBlobContainerAsyncClient("container"),
                        NoOpRequestProfilerLimiter.INSTANCE, config);
        Thread caller = new Thread(() -> {
            try {
                download.run(downloader);
            } catch (Throwable e) { // NOSONAR: reported by the test thread
                failure.set(e);
            }
        });
        caller.start();
        assertTrue("the middle block was not requested: " + failure.get(),
                service.middleBlockRequested.await(30, TimeUnit.SECONDS));
        return caller;
    }

    /**
     * Waits for the download to have written the blob's last block, wherever it writes, while the middle one is held.
     */
    private void awaitLastBlockStaged() throws Exception {
        long deadline = System.nanoTime() + 30_000_000_000L;
        while (System.nanoTime() < deadline) {
            try (Stream<Path> paths = Files.walk(dir.toPath())) {
                if (paths.anyMatch(path -> path.toFile().isFile() && path.toFile().length() == BLOB_SIZE)) {
                    return;
                }
            }
            Thread.sleep(20);
        }
        fail("the last block was not written");
    }

    private Path stagedFile() throws IOException {
        Path staging = new File(dir, ".downloads").toPath();
        if (!Files.exists(staging)) {
            return null;
        }
        try (Stream<Path> paths = Files.walk(staging)) {
            return paths.filter(Files::isRegularFile).findFirst().orElse(null);
        }
    }

    /**
     * Holds one blob, {@link #KEY}. Lists it, and serves its ranges, except the middle block's until it is released.
     */
    private final class FakeBlobService implements HttpClient {
        private static final Pattern RANGE = Pattern.compile("bytes=(\\d+)-(\\d*)");
        private final CountDownLatch middleBlockRequested = new CountDownLatch(1);
        private final CompletableFuture<Void> releaseMiddleBlock = new CompletableFuture<>();

        @Override
        public Mono<HttpResponse> send(HttpRequest request) {
            String query = request.getUrl().getQuery();
            if (query != null && query.contains("comp=list")) {
                String xml = "<?xml version=\"1.0\" encoding=\"utf-8\"?><EnumerationResults><Blobs><Blob><Name>" + KEY
                        + "</Name><Properties><Content-Length>" + BLOB_SIZE
                        + "</Content-Length><BlobType>BlockBlob</BlobType></Properties></Blob></Blobs><NextMarker/>"
                        + "</EnumerationResults>";
                HttpHeaders headers = new HttpHeaders().set(HttpHeaderName.CONTENT_TYPE, "application/xml");
                return Mono.just(new FakeResponse(request, 200, headers, xml.getBytes(StandardCharsets.UTF_8)));
            }
            Matcher range = RANGE.matcher(String.valueOf(request.getHeaders().getValue("x-ms-range")));
            assertTrue("not a range request: " + request.getUrl(), range.matches());
            int from = Integer.parseInt(range.group(1));
            int to = range.group(2).isEmpty() ? BLOB_SIZE : Math.min(BLOB_SIZE, Integer.parseInt(range.group(2)) + 1);
            HttpHeaders headers = new HttpHeaders()
                    .set(HttpHeaderName.CONTENT_RANGE, "bytes " + from + "-" + (to - 1) + "/" + BLOB_SIZE)
                    .set(HttpHeaderName.CONTENT_LENGTH, String.valueOf(to - from)).set(HttpHeaderName.ETAG, "\"etag\"")
                    .set(HttpHeaderName.fromString("x-ms-blob-type"), "BlockBlob");
            Mono<HttpResponse> response =
                    Mono.just(new FakeResponse(request, 206, headers, Arrays.copyOfRange(content, from, to)));
            if (from == 0 || to == BLOB_SIZE) {
                return response;
            }
            middleBlockRequested.countDown();
            return Mono.fromFuture(releaseMiddleBlock, true).then(response);
        }
    }

    private static final class FakeResponse extends HttpResponse {
        private final int status;
        private final HttpHeaders headers;
        private final byte[] body;

        private FakeResponse(HttpRequest request, int status, HttpHeaders headers, byte[] body) {
            super(request);
            this.status = status;
            this.headers = headers;
            this.body = body;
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
            return Flux.defer(() -> Flux.just(ByteBuffer.wrap(body)));
        }

        @Override
        public Mono<byte[]> getBodyAsByteArray() {
            return Mono.just(body);
        }

        @Override
        public Mono<String> getBodyAsString() {
            return getBodyAsString(StandardCharsets.UTF_8);
        }

        @Override
        public Mono<String> getBodyAsString(Charset charset) {
            return Mono.just(new String(body, charset));
        }
    }
}
