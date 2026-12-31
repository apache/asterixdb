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
package org.apache.asterix.external.util.aws.s3;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.config.ExternalProperties;
import org.apache.asterix.external.util.aws.AwsConstants;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapred.JobConf;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/**
 * Readers with different credentials read Parquet from a fake S3, through the S3 Hadoop setup
 * ({@link S3Utils#configureAwsS3HdfsJobConf}) and the Parquet file reader the S3 Parquet reader uses. Every S3
 * request a reader causes must be signed with that reader's own access key.
 * <p>
 * Assumed roles are not covered: Hadoop sends STS calls to https on port 443 only, which a local fake cannot
 * serve.
 */
public class S3HadoopFileSystemCacheTest {

    private static final Pattern ACCESS_KEY = Pattern.compile("Credential=([^/]+)/");
    private static final int QUERIES_PER_READER = 3;

    private final List<String> signedWith = new CopyOnWriteArrayList<>();
    private HttpServer s3;
    private ExecutorService s3Threads;
    private byte[] parquet;

    @Before
    public void setUp() throws Exception {
        FileSystem.closeAll();
        parquet = writeParquet();
        s3Threads = Executors.newCachedThreadPool();
        s3 = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        s3.createContext("/", ex -> {
            try {
                handleS3(ex);
            } catch (Throwable t) {
                ex.close();
            }
        });
        s3.setExecutor(s3Threads);
        s3.start();
    }

    @After
    public void tearDown() throws Exception {
        FileSystem.closeAll();
        s3.stop(0);
        s3Threads.shutdownNow();
    }

    @Test
    public void readersOfTheSameBucketUseTheirOwnCredentials() throws Exception {
        Map<String, String> readerA = settings("AKIAAAAAAAAAAAAAAAAA");
        Map<String, String> readerB = settings("AKIABBBBBBBBBBBBBBBB");
        for (int q = 0; q < QUERIES_PER_READER; q++) {
            assertSignedOnlyWith("AKIAAAAAAAAAAAAAAAAA", read(readerA, "bucket"));
            assertSignedOnlyWith("AKIABBBBBBBBBBBBBBBB", read(readerB, "bucket"));
        }
    }

    @Test
    public void readersOfDifferentBucketsUseTheirOwnCredentials() throws Exception {
        Map<String, String> readerA = settings("AKIAAAAAAAAAAAAAAAAA");
        Map<String, String> readerB = settings("AKIABBBBBBBBBBBBBBBB");
        for (int q = 0; q < QUERIES_PER_READER; q++) {
            assertSignedOnlyWith("AKIAAAAAAAAAAAAAAAAA", read(readerA, "bucket-a"));
            assertSignedOnlyWith("AKIABBBBBBBBBBBBBBBB", read(readerB, "bucket-b"));
        }
    }

    @Test
    public void changedCredentialsTakeEffectAtOnce() throws Exception {
        assertSignedOnlyWith("AKIAOLDOLDOLDOLDOLDO", read(settings("AKIAOLDOLDOLDOLDOLDO"), "bucket"));
        assertSignedOnlyWith("AKIANEWNEWNEWNEWNEWN", read(settings("AKIANEWNEWNEWNEWNEWN"), "bucket"));
    }

    @Test
    public void s3HadoopConfigurationDisablesTheFileSystemCache() throws Exception {
        assertTrue(conf(settings("AKIAAAAAAAAAAAAAAAAA")).getBoolean("fs.s3a.impl.disable.cache", false));
    }

    /**
     * Reads the Parquet object as a new query with {@code settings} would, from a configuration built from scratch
     *
     * @return the access keys that signed the S3 requests of this read
     */
    private Set<String> read(Map<String, String> settings, String bucket) throws Exception {
        signedWith.clear();
        JobConf conf = conf(settings);
        Path path = new Path("s3a://" + bucket + "/data.parquet");
        try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))) {
            assertEquals(10, reader.getRecordCount());
            reader.readNextRowGroup();
        }
        return new TreeSet<>(signedWith);
    }

    private static void assertSignedOnlyWith(String accessKey, Set<String> signers) {
        assertEquals("S3 requests must be signed with the reader's own key", Set.of(accessKey), signers);
    }

    private Map<String, String> settings(String accessKey) {
        Map<String, String> settings = new HashMap<>();
        settings.put(AwsConstants.REGION_FIELD_NAME, "us-east-1");
        settings.put(AwsConstants.SERVICE_END_POINT_FIELD_NAME, "http://127.0.0.1:" + s3.getAddress().getPort());
        settings.put(S3Constants.PATH_STYLE_ADDRESSING_FIELD_NAME, "true");
        settings.put(AwsConstants.ACCESS_KEY_ID_FIELD_NAME, accessKey);
        settings.put(AwsConstants.SECRET_ACCESS_KEY_FIELD_NAME, "secret-of-" + accessKey);
        return settings;
    }

    private static JobConf conf(Map<String, String> settings) throws Exception {
        IApplicationContext appCtx = mock(IApplicationContext.class);
        ExternalProperties props = mock(ExternalProperties.class);
        when(props.getAwsAssumeRoleDuration()).thenReturn(900);
        when(appCtx.getExternalProperties()).thenReturn(props);
        JobConf conf = new JobConf();
        S3Utils.configureAwsS3HdfsJobConf(appCtx, conf, new HashMap<>(settings));
        // the fake serves plain ranged GETs; keep a failure fast instead of retrying against it
        conf.set("fs.s3a.input.stream.type", "classic");
        conf.set("fs.s3a.attempts.maximum", "1");
        conf.set("fs.s3a.retry.limit", "1");
        return conf;
    }

    private void handleS3(HttpExchange ex) throws IOException {
        ex.getRequestBody().readAllBytes();
        Matcher m = ACCESS_KEY.matcher(String.valueOf(ex.getRequestHeaders().getFirst("Authorization")));
        signedWith.add(m.find() ? m.group(1) : "unsigned");
        String method = ex.getRequestMethod();
        if (ex.getRequestURI().getPath().endsWith("/data.parquet")) {
            ex.getResponseHeaders().add("ETag", "\"e1\"");
            ex.getResponseHeaders().add("Last-Modified", "Tue, 01 Dec 2026 00:00:00 GMT");
            ex.getResponseHeaders().add("Content-Type", "application/octet-stream");
            ex.getResponseHeaders().add("Accept-Ranges", "bytes");
            if ("HEAD".equals(method)) {
                ex.getResponseHeaders().add("Content-Length", String.valueOf(parquet.length));
                ex.sendResponseHeaders(200, -1);
                ex.close();
                return;
            }
            int start = 0;
            int end = parquet.length - 1;
            int status = 200;
            String range = ex.getRequestHeaders().getFirst("Range");
            if (range != null && range.startsWith("bytes=")) {
                String[] bounds = range.substring(6).split("-", -1);
                if (bounds[0].isEmpty()) {
                    start = Math.max(0, parquet.length - Integer.parseInt(bounds[1]));
                } else {
                    start = Integer.parseInt(bounds[0]);
                    if (!bounds[1].isEmpty()) {
                        end = Math.min(end, Integer.parseInt(bounds[1]));
                    }
                }
                status = 206;
                ex.getResponseHeaders().add("Content-Range", "bytes " + start + "-" + end + "/" + parquet.length);
            }
            byte[] body = Arrays.copyOfRange(parquet, start, end + 1);
            ex.sendResponseHeaders(status, body.length);
            try (OutputStream out = ex.getResponseBody()) {
                out.write(body);
            }
            return;
        }
        if ("HEAD".equals(method)) {
            ex.sendResponseHeaders(404, -1);
            ex.close();
            return;
        }
        byte[] body = "<Error><Code>NoSuchKey</Code><Message>none</Message></Error>".getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/xml");
        ex.sendResponseHeaders(404, body.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(body);
        }
    }

    private static byte[] writeParquet() throws IOException {
        File dir = Files.createTempDirectory("s3a-cache-test").toFile();
        File file = new File(dir, "data.parquet");
        MessageType schema = MessageTypeParser.parseMessageType("message r { required int32 id; }");
        SimpleGroupFactory groups = new SimpleGroupFactory(schema);
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new Path(file.toURI()))
                .withConf(new Configuration()).withType(schema).build()) {
            for (int i = 0; i < 10; i++) {
                writer.write(groups.newGroup().append("id", i));
            }
        }
        byte[] bytes = Files.readAllBytes(file.toPath());
        file.delete();
        new File(dir, ".data.parquet.crc").delete();
        dir.delete();
        return bytes;
    }
}
