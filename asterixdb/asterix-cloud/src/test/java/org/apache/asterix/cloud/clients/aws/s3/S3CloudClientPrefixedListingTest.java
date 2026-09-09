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

import static org.apache.asterix.common.utils.StorageConstants.STORAGE_ROOT_DIR_NAME;
import static org.junit.Assert.assertEquals;

import java.net.ServerSocket;
import java.net.URI;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.apache.asterix.cloud.clients.CloudFile;
import org.apache.asterix.cloud.clients.ICloudGuardian;
import org.apache.asterix.common.utils.Partitions;
import org.apache.asterix.common.utils.StoragePathUtil;
import org.apache.hyracks.api.util.IoUtil;
import org.apache.hyracks.util.StorageUtil;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import io.findify.s3mock.S3Mock;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/**
 * The cloud call sites read partition numbers off the keys {@link S3CloudClient#listObjects} returns, with the
 * same parser that only accepts a path starting at the storage root. That holds only if the client strips its
 * configured key prefix before handing the keys back, so a bucket shared under a prefix must still list as
 * {@code storage/partition_<n>/...}.
 */
public class S3CloudClientPrefixedListingTest {

    private static final String BUCKET = "prefixed-listing";
    private static final String REGION = "us-west-2";
    private static final String PREFIX = "tenant-a/";
    private static S3Mock server;
    private static S3Client raw;
    private static S3CloudClient cloudClient;

    @BeforeClass
    public static void setUp() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        String endpoint = "http://127.0.0.1:" + port;
        server = new S3Mock.Builder().withPort(port).withInMemoryBackend().build();
        server.start();
        raw = S3Client.builder().region(Region.of(REGION)).credentialsProvider(AnonymousCredentialsProvider.create())
                .endpointOverride(URI.create(endpoint)).build();
        raw.createBucket(CreateBucketRequest.builder().bucket(BUCKET).build());
        for (String key : new String[] { "storage/partition_3/Default/dv/ds/0/idx/c_0",
                "storage/partition_-1/Metadata/x", "storage/partition_10/Default/dv/ds/0/idx/c_0" }) {
            raw.putObject(PutObjectRequest.builder().bucket(BUCKET).key(PREFIX + key).build(),
                    RequestBody.fromString("x"));
        }
        S3ClientConfig config = new S3ClientConfig(REGION, endpoint, PREFIX, true, Collections.emptyList(), 0,
                StorageUtil.getIntSizeInBytes(5, StorageUtil.StorageUnit.MEGABYTE),
                S3ClientConfig.S3ParallelDownloaderClientType.ASYNC, false);
        cloudClient = new S3CloudClient(config, ICloudGuardian.NoOpCloudGuardian.INSTANCE);
    }

    @AfterClass
    public static void tearDown() {
        if (cloudClient != null) {
            cloudClient.close();
        }
        if (raw != null) {
            raw.close();
        }
        if (server != null) {
            server.shutdown();
        }
    }

    @Test
    public void listedKeysCarryNoPrefixAndReadBackAsTheirPartitions() throws Exception {
        Map<String, Integer> partitionByKey = new TreeMap<>();
        for (CloudFile file : cloudClient.listObjects(BUCKET, STORAGE_ROOT_DIR_NAME, IoUtil.NO_OP_FILTER)) {
            partitionByKey.put(file.getPath(), StoragePathUtil.getPartitionNumFromRelativePath(file.getPath()));
        }
        assertEquals(Map.of("storage/partition_3/Default/dv/ds/0/idx/c_0", 3, "storage/partition_-1/Metadata/x", -1,
                "storage/partition_10/Default/dv/ds/0/idx/c_0", 10), partitionByKey);
    }

    /** The filter the lazy IO manager applies when choosing what to download for the partitions it owns. */
    @Test
    public void filteringByOwnedPartitionsKeepsExactlyThoseKeys() throws Exception {
        Partitions owned = new Partitions(Set.of(3));
        long kept = cloudClient.listObjects(BUCKET, STORAGE_ROOT_DIR_NAME, IoUtil.NO_OP_FILTER).stream()
                .filter(f -> owned.contains(StoragePathUtil.getPartitionNumFromRelativePath(f.getPath()))).count();
        assertEquals(1, kept);
    }
}
