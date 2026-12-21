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
package org.apache.asterix.test.atomic_statements;

import static org.apache.asterix.api.common.LocalCloudUtilAdobeMock.fillConfigTemplate;
import static org.apache.asterix.test.cloud_storage.CloudStorageTest.CONFIG_FILE_TEMPLATE;
import static org.apache.asterix.test.cloud_storage.CloudStorageTest.MOCK_SERVER_HOSTNAME_FRAGMENT;
import static org.apache.hyracks.util.file.FileUtil.joinPath;

import java.util.Arrays;
import java.util.Map;

import org.apache.asterix.api.common.AsterixHyracksIntegrationUtil;
import org.apache.asterix.api.common.LocalCloudUtilAdobeMock;
import org.apache.asterix.common.api.INcApplicationContext;
import org.apache.asterix.common.config.CloudProperties;
import org.apache.asterix.common.dataflow.DatasetLocalResource;
import org.apache.asterix.common.metadata.DataverseName;
import org.apache.asterix.common.metadata.MetadataConstants;
import org.apache.asterix.common.storage.ResourceReference;
import org.apache.asterix.common.utils.Partitions;
import org.apache.asterix.common.utils.StorageConstants;
import org.apache.asterix.metadata.MetadataManager;
import org.apache.asterix.metadata.MetadataTransactionContext;
import org.apache.asterix.metadata.bootstrap.MetadataPrimaryIndexes;
import org.apache.asterix.test.common.TestExecutor;
import org.apache.asterix.testframework.context.TestCaseContext.OutputFormat;
import org.apache.asterix.transaction.management.resource.PersistentLocalResourceRepository;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IIOManager;
import org.apache.hyracks.storage.common.LocalResource;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import com.adobe.testing.s3mock.testcontainers.S3MockContainer;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A crash between the cloud and the local deletes of a metadata transaction log leaves the log of a settled statement
 * on local disk only. A restart that keeps the local data must not roll that statement back.
 */
public class AtomicMetadataLeftoverLogTest {
    private static final String CONFIG_FILE = joinPath("target", "cc-cloud-storage-leftover-log.conf");
    private static final String LEFTOVER_LOG = joinPath(StorageConstants.METADATA_TXN_NOWAL_DIR_NAME,
            StorageConstants.PARTITION_DIR_PREFIX + StorageConstants.METADATA_PARTITION, "TxnId:1000000.log");
    private static final String DATAVERSE = "dv";

    private static final TestExecutor TEST_EXECUTOR = new TestExecutor();

    private final AsterixHyracksIntegrationUtil integrationUtil = new AsterixHyracksIntegrationUtil();

    @Before
    public void setUp() throws Exception {
        S3MockContainer s3Mock = LocalCloudUtilAdobeMock.startS3CloudEnvironment(true);
        fillConfigTemplate(MOCK_SERVER_HOSTNAME_FRAGMENT + s3Mock.getHttpServerPort(), CONFIG_FILE_TEMPLATE,
                CONFIG_FILE);
        // Unlike the selective policy, the lazy one lists the logs locally once every file is cached
        integrationUtil.addOption(CloudProperties.Option.CLOUD_STORAGE_CACHE_POLICY, "lazy");
        integrationUtil.setGracefulShutdown(false);
        integrationUtil.init(true, CONFIG_FILE);
    }

    @After
    public void tearDown() throws Exception {
        try {
            integrationUtil.deinit(true);
        } finally {
            LocalCloudUtilAdobeMock.shutdownSilently();
        }
    }

    @Test
    public void aSettledStatementSurvivesARestart() throws Exception {
        // Creating a dataverse flushes the Dataverse index once, too few components to be merged: as after a crash, the
        // statement's component is still apart from the earlier ones
        TEST_EXECUTOR.executeSqlppUpdateOrDdl("CREATE DATAVERSE " + DATAVERSE + ";", OutputFormat.CLEAN_JSON);
        FileReference leftover = writeLeftoverLog(metadataNode());

        integrationUtil.deinit(false);
        Assert.assertTrue(leftover.getFile().exists());
        integrationUtil.init(false, CONFIG_FILE);

        Assert.assertTrue("the statement was rolled back", dataverseExists());
        Assert.assertFalse(leftover.getFile().exists());
    }

    private static boolean dataverseExists() throws Exception {
        MetadataTransactionContext txn = MetadataManager.INSTANCE.beginTransaction();
        try {
            return MetadataManager.INSTANCE.getDataverse(txn, MetadataConstants.DEFAULT_DATABASE,
                    DataverseName.createSinglePartName(DATAVERSE)) != null;
        } finally {
            MetadataManager.INSTANCE.commitTransaction(txn);
        }
    }

    private INcApplicationContext metadataNode() {
        return Arrays.stream(integrationUtil.ncs).map(nc -> (INcApplicationContext) nc.getApplicationContext())
                .filter(ctx -> ctx.getReplicaManager().getPartitions().contains(StorageConstants.METADATA_PARTITION))
                .findFirst().orElseThrow();
    }

    /**
     * Writes, on local disk only, the log of the last statement to have changed the Dataverse metadata index
     */
    private static FileReference writeLeftoverLog(INcApplicationContext ctx) throws Exception {
        int datasetId = MetadataPrimaryIndexes.PROPERTIES_DATAVERSE.getDatasetId();
        LocalResource index = ((PersistentLocalResourceRepository) ctx.getLocalResourceRepository())
                .getResources(r -> ((DatasetLocalResource) r.getResource()).getDatasetId() == datasetId,
                        Partitions.singleton(StorageConstants.METADATA_PARTITION))
                .values().iterator().next();
        long componentId = ctx.getIndexCheckpointManagerProvider().get(ResourceReference.ofIndex(index.getPath()))
                .getLatest().getLastComponentId();
        Map<String, Object> log = Map.of("txnId", 1000000, "resourceMap",
                Map.of(index.getPath(), Map.of("minId", componentId, "maxId", componentId)));

        IIOManager localIoManager = ctx.getIoManager();
        FileReference logFile = localIoManager.resolve(LEFTOVER_LOG);
        localIoManager.overwrite(logFile, new ObjectMapper().writeValueAsBytes(log));
        return logFile;
    }
}
