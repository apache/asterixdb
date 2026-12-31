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
package org.apache.asterix.cloud;

import static org.apache.asterix.common.utils.StorageConstants.METADATA_PARTITION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.util.Collections;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.asterix.cloud.clients.ICloudGuardian;
import org.apache.asterix.common.config.CloudProperties;
import org.apache.asterix.common.config.PropertiesAccessor;
import org.apache.asterix.common.utils.Partitions;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.control.common.application.ConfigManagerApplicationConfig;
import org.apache.hyracks.control.common.config.ConfigManager;
import org.apache.hyracks.control.nc.io.DefaultDeviceResolver;
import org.apache.hyracks.control.nc.io.IOManager;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.findify.s3mock.S3Mock;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * A metadata transaction log is deleted from the cloud before it is deleted locally, so a crash between the two leaves
 * the log of a settled statement on local disk only. Whatever the caching policy, the metadata node's bootstrap must
 * delete it before the rollback of metadata transactions lists the log dir, or that statement is rolled back.
 */
public class MetadataTxnLogBootstrapTest {
    private static final String LOG_DIR = "mtd-txn-logs/partition_-1";
    private static final String LEFTOVER = LOG_DIR + "/TxnId:111.log";
    private static final String OUTSTANDING = LOG_DIR + "/TxnId:13.log";
    // A data file only in the cloud keeps the lazy policy on its cloud-backed accessor
    private static final String UNCACHED = "storage/partition_0/Default/dv/ds/0/ds/2026-10-27-1_2026-10-27-1_b";

    private static S3Mock s3Mock;
    private static S3Client s3;
    private static String endpoint;
    private static int buckets;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private String bucket;
    private IOManager localIoManager;

    @BeforeClass
    public static void startCloud() throws IOException {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        s3Mock = new S3Mock.Builder().withPort(port).withInMemoryBackend().build();
        s3Mock.start();
        endpoint = "http://127.0.0.1:" + port;
        s3 = S3Client.builder().region(Region.US_WEST_2).credentialsProvider(AnonymousCredentialsProvider.create())
                .endpointOverride(URI.create(endpoint)).forcePathStyle(true).build();
    }

    @AfterClass
    public static void stopCloud() {
        s3.close();
        s3Mock.shutdown();
    }

    @Before
    public void setUp() throws Exception {
        bucket = "bucket" + buckets++;
        s3.createBucket(b -> b.bucket(bucket));
        localIoManager = new IOManager(Collections.singletonList(new IODeviceHandle(folder.getRoot(), "workspace")),
                new DefaultDeviceResolver(), 1, 10);
        // TxnId:13's statement was cut short, and TxnId:111's log was deleted from the cloud only
        writeCloud(OUTSTANDING);
        writeLocal(OUTSTANDING);
        writeLocal(LEFTOVER);
    }

    @After
    public void tearDown() throws IOException {
        localIoManager.close();
    }

    @Test
    public void lazyWithEverythingCached() throws Exception {
        assertOnlyOutstandingLogListed(lazy(false));
    }

    @Test
    public void lazyWithUncachedFiles() throws Exception {
        writeCloud(UNCACHED);
        assertOnlyOutstandingLogListed(lazy(false));
    }

    @Test
    public void selective() throws Exception {
        assertOnlyOutstandingLogListed(lazy(true));
    }

    @Test
    public void eager() throws Exception {
        assertOnlyOutstandingLogListed(new EagerCloudIOManager(localIoManager, cloudProperties(), null,
                ICloudGuardian.NoOpCloudGuardian.INSTANCE));
    }

    /**
     * What the downloads of a killed process left in the staging directory is deleted, and the files it was
     * downloading are downloaded again.
     */
    @Test
    public void interruptedDownloadsAreDeletedAndRepeated() throws Exception {
        String leftover = ".downloads/attempt/" + UNCACHED;
        writeCloud(UNCACHED);
        writeLocal(leftover);
        eager();
        assertFalse(localIoManager.exists(localIoManager.resolve(leftover)));
        assertTrue(localIoManager.exists(localIoManager.resolve(UNCACHED)));
    }

    private void assertOnlyOutstandingLogListed(AbstractCloudIOManager ioManager) throws Exception {
        try {
            ioManager.bootstrap(Partitions.singleton(0), Collections.emptyList(), true, METADATA_PARTITION, false);
            // Listed as the rollback of metadata transactions lists them
            Set<String> logs = ioManager.list(ioManager.resolve(LOG_DIR)).stream().map(FileReference::getRelativePath)
                    .collect(Collectors.toSet());
            assertEquals(Set.of(OUTSTANDING), logs);
        } finally {
            ioManager.close();
        }
    }

    private LazyCloudIOManager lazy(boolean selective) throws Exception {
        return new LazyCloudIOManager(localIoManager, cloudProperties(), null, selective,
                ICloudGuardian.NoOpCloudGuardian.INSTANCE);
    }

    private CloudProperties cloudProperties() throws Exception {
        ConfigManager configManager = new ConfigManager();
        configManager.register(CloudProperties.Option.values());
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_SCHEME, "s3");
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_BUCKET, bucket);
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_REGION, Region.US_WEST_2.id());
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_ENDPOINT, endpoint);
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_ANONYMOUS_AUTH, true);
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_FORCE_PATH_STYLE, true);
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_S3_PARALLEL_DOWNLOADER_CLIENT_TYPE, "async");
        return new CloudProperties(PropertiesAccessor.getInstance(new ConfigManagerApplicationConfig(configManager)));
    }

    private void writeCloud(String path) {
        s3.putObject(b -> b.bucket(bucket).key(path), RequestBody.fromBytes("{}".getBytes()));
    }

    private void writeLocal(String path) throws Exception {
        localIoManager.overwrite(localIoManager.resolve(path), "{}".getBytes());
    }
}
