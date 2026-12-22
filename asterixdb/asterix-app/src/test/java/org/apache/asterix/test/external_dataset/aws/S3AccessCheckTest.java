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
package org.apache.asterix.test.external_dataset.aws;

import static org.apache.asterix.external.util.aws.AwsConstants.ACCESS_KEY_ID_FIELD_NAME;
import static org.apache.asterix.external.util.aws.AwsConstants.REGION_FIELD_NAME;
import static org.apache.asterix.external.util.aws.AwsConstants.SECRET_ACCESS_KEY_FIELD_NAME;
import static org.apache.asterix.external.util.aws.AwsConstants.SERVICE_END_POINT_FIELD_NAME;
import static org.apache.asterix.external.util.aws.s3.S3Constants.PATH_STYLE_ADDRESSING_FIELD_NAME;

import java.net.ServerSocket;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.external.util.ExternalDataConstants;
import org.apache.asterix.external.util.access.ExternalAccessCheck;
import org.apache.asterix.external.util.access.IExternalAccessReport;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import io.findify.s3mock.S3Mock;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Object;

/**
 * Runs the access check against a real S3 endpoint, an in-process mock, so that the requests it sends are the ones
 * a store accepts.
 */
public class S3AccessCheckTest {

    private static final String REGION = "us-west-2";
    private static final String BUCKET = "access-check";

    private static S3Mock server;
    private static S3Client client;
    private static String endpoint;

    private final List<String> stages = new ArrayList<>();
    private final List<CompilationException> failures = new ArrayList<>();
    private final IExternalAccessReport report = new IExternalAccessReport() {
        @Override
        public void passed(String stage, String detail) {
            stages.add(stage + ":passed");
        }

        @Override
        public void failed(String stage, CompilationException error) {
            stages.add(stage + ":failed");
            failures.add(error);
        }

        @Override
        public void undetermined(String stage, String detail) {
            stages.add(stage + ":undetermined");
        }
    };

    @BeforeClass
    public static void start() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        endpoint = "http://127.0.0.1:" + port;
        server = new S3Mock.Builder().withPort(port).withInMemoryBackend().build();
        server.start();
        client = S3Client.builder().region(Region.of(REGION)).endpointOverride(URI.create(endpoint))
                .credentialsProvider(AnonymousCredentialsProvider.create()).forcePathStyle(true).build();
        client.createBucket(b -> b.bucket(BUCKET));
        client.putObject(b -> b.bucket(BUCKET).key("data/one.json"), RequestBody.fromString("{}"));
    }

    @AfterClass
    public static void stop() {
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.shutdown();
        }
    }

    private static Map<String, String> s3(String serviceEndpoint, boolean withKeys) {
        Map<String, String> configuration = new HashMap<>();
        configuration.put(ExternalDataConstants.KEY_EXTERNAL_SOURCE_TYPE, "s3");
        configuration.put(REGION_FIELD_NAME, REGION);
        configuration.put(SERVICE_END_POINT_FIELD_NAME, serviceEndpoint);
        configuration.put(PATH_STYLE_ADDRESSING_FIELD_NAME, "true");
        if (withKeys) {
            configuration.put(ACCESS_KEY_ID_FIELD_NAME, "key");
            configuration.put(SECRET_ACCESS_KEY_FIELD_NAME, "secret");
        }
        return configuration;
    }

    private List<S3Object> objects() {
        return client.listObjectsV2(b -> b.bucket(BUCKET)).contents();
    }

    @Test
    public void endpointAndCredentialsAlone() throws Exception {
        ExternalAccessCheck.check(null, s3(endpoint, true), null, null, false, report);
        Assert.assertEquals(List.of("authenticate:passed"), stages);
    }

    @Test
    public void anonymousEndpointAlone() throws Exception {
        ExternalAccessCheck.check(null, s3(endpoint, false), null, null, false, report);
        Assert.assertEquals(List.of("connect:passed"), stages);
    }

    @Test
    public void unreachableEndpointFailsConnect() throws Exception {
        int unused;
        try (ServerSocket socket = new ServerSocket(0)) {
            unused = socket.getLocalPort();
        }
        ExternalAccessCheck.check(null, s3("http://127.0.0.1:" + unused, true), null, null, false, report);
        Assert.assertEquals(List.of("connect:failed"), stages);
        Assert.assertEquals(ErrorCode.EXTERNAL_SOURCE_ERROR.intValue(), failures.get(0).getErrorCode());
    }

    @Test
    public void readsUnderAPrefix() throws Exception {
        ExternalAccessCheck.check(null, s3(endpoint, true), BUCKET, "data/", false, report);
        Assert.assertEquals(List.of("read:passed"), stages);
    }

    @Test
    public void missingContainerFailsRead() throws Exception {
        ExternalAccessCheck.check(null, s3(endpoint, true), "no-such-bucket", null, false, report);
        Assert.assertEquals(List.of("read:failed"), stages);
        Assert.assertEquals(ErrorCode.EXTERNAL_SOURCE_ERROR.intValue(), failures.get(0).getErrorCode());
    }

    @Test
    public void writeLeavesNothingBehind() throws Exception {
        int before = objects().size();
        ExternalAccessCheck.check(null, s3(endpoint, true), BUCKET, "out", true, report);
        Assert.assertEquals(List.of("read:passed", "write:passed"), stages);
        Assert.assertEquals(before, objects().size());
    }

    @Test
    public void writeToAMissingContainerFailsBothStages() throws Exception {
        ExternalAccessCheck.check(null, s3(endpoint, true), "no-such-bucket", null, true, report);
        Assert.assertEquals(List.of("read:failed", "write:failed"), stages);
        Assert.assertEquals(ErrorCode.EXTERNAL_SINK_ERROR.intValue(), failures.get(1).getErrorCode());
    }
}
