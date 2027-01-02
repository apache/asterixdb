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
package org.apache.asterix.test.external_dataset.google;

import static org.apache.hyracks.util.file.FileUtil.joinPath;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.zip.GZIPOutputStream;

import org.apache.asterix.test.common.TestExecutor;
import org.apache.asterix.test.external_dataset.ExternalDatasetTestUtils;
import org.apache.asterix.test.runtime.LangExecutionUtil;
import org.apache.asterix.testframework.context.TestCaseContext;
import org.apache.asterix.testframework.context.TestFileContext;
import org.apache.asterix.testframework.xml.TestCase;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.MethodSorters;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import com.google.cloud.NoCredentials;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;

/**
 * Runs the external dataset tests against a fake GCS server
 */
@RunWith(Parameterized.class)
@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class GCSExternalDatasetTest {

    private static final Logger LOGGER = LogManager.getLogger();

    private static final String SUITE_TESTS = "testsuite_external_dataset_gcs.xml";
    private static final String ONLY_TESTS = "only_external_dataset.xml";
    private static final String TEST_CONFIG_FILE_NAME = "src/main/resources/cc.conf";

    private static final String JSON_DATA_PATH = joinPath("data", "json");
    private static final String CSV_DATA_PATH = joinPath("data", "csv");
    private static final String TSV_DATA_PATH = joinPath("data", "tsv");
    private static final String PLAYGROUND_BUCKET = "playground";

    private static final String FAKE_GCS_IMAGE = "fsouza/fake-gcs-server:1.56.1";
    private static final int FAKE_GCS_PORT = 4443;
    private static final String PROJECT_ID = "asterixdb-gcs-test-project-id";

    private static GenericContainer<?> fakeGcs;
    private static String endpoint;
    private static Storage storage;

    protected TestCaseContext tcCtx;

    public GCSExternalDatasetTest(TestCaseContext tcCtx) {
        this.tcCtx = tcCtx;
    }

    @BeforeClass
    public static void setUp() throws Exception {
        fakeGcs = new GenericContainer<>(FAKE_GCS_IMAGE).withExposedPorts(FAKE_GCS_PORT)
                .withCommand("-scheme", "http", "-port", String.valueOf(FAKE_GCS_PORT), "-backend", "memory")
                .waitingFor(Wait.forHttp("/storage/v1/b?project=" + PROJECT_ID).forPort(FAKE_GCS_PORT));
        fakeGcs.start();
        endpoint = "http://" + fakeGcs.getHost() + ":" + fakeGcs.getMappedPort(FAKE_GCS_PORT);
        LOGGER.info("fake GCS server is running at {}", endpoint);

        storage = StorageOptions.newBuilder().setHost(endpoint).setCredentials(NoCredentials.getInstance())
                .setProjectId(PROJECT_ID).build().getService();
        createBucket(PLAYGROUND_BUCKET);
        ExternalDatasetTestUtils.setDataPaths(JSON_DATA_PATH, CSV_DATA_PATH, TSV_DATA_PATH);
        ExternalDatasetTestUtils.setUploaders(GCSExternalDatasetTest::loadPlaygroundData, null, null, null, null);
        ExternalDatasetTestUtils.loadJsonFiles();

        LangExecutionUtil.setUp(TEST_CONFIG_FILE_NAME, new GCSTestExecutor());
    }

    @AfterClass
    public static void tearDown() throws Exception {
        try {
            LangExecutionUtil.tearDown();
        } finally {
            if (storage != null) {
                storage.close();
            }
            fakeGcs.stop();
        }
    }

    @Parameters(name = "GCSExternalDatasetTest {index}: {0}")
    public static Collection<Object[]> tests() throws Exception {
        return LangExecutionUtil.tests(ONLY_TESTS, SUITE_TESTS);
    }

    @Test
    public void test() throws Exception {
        LangExecutionUtil.test(tcCtx);
    }

    private static void createBucket(String bucket) {
        LOGGER.info("Creating bucket {}", bucket);
        storage.create(BucketInfo.of(bucket));
    }

    private static void loadPlaygroundData(String key, String content, boolean fromFile, boolean gzipped) {
        try {
            byte[] bytes = fromFile ? Files.readAllBytes(Path.of(content)) : content.getBytes(StandardCharsets.UTF_8);
            storage.create(BlobInfo.newBuilder(PLAYGROUND_BUCKET, key).build(), gzipped ? gzip(bytes) : bytes);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static byte[] gzip(byte[] bytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (GZIPOutputStream gzipOut = new GZIPOutputStream(out)) {
            gzipOut.write(bytes);
        }
        return out.toByteArray();
    }

    private static class GCSTestExecutor extends TestExecutor {

        @Override
        protected String setGCSTemplateDefault(String str) {
            return str.replace("%template%", "(\"endpoint\"=\"" + endpoint + "\")").replace("%template_colons%",
                    "\"endpoint\":\"" + endpoint + "\"");
        }

        @Override
        public void executeTestFile(TestCaseContext testCaseCtx, TestFileContext ctx, Map<String, Object> variableCtx,
                String statement, boolean isDmlRecoveryTest, ProcessBuilder pb, TestCase.CompilationUnit cUnit,
                MutableInt queryCount, List<TestFileContext> expectedResultFileCtxs, File testFile, String actualPath)
                throws Exception {
            if ("container".equals(ctx.getType())) {
                // <bucket>
                String bucket = stripAllComments(statement).trim();
                if (bucket.contains(" ")) {
                    throw new IllegalArgumentException("only creating an empty bucket is supported: " + bucket);
                }
                createBucket(bucket);
            } else {
                super.executeTestFile(testCaseCtx, ctx, variableCtx, statement, isDmlRecoveryTest, pb, cUnit,
                        queryCount, expectedResultFileCtxs, testFile, actualPath);
            }
        }
    }
}
