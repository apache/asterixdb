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
package org.apache.asterix.external.util.iceberg;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.apache.asterix.external.util.ExternalDataConstants;
import org.apache.asterix.external.util.RecordingMap;
import org.apache.asterix.external.util.aws.AwsConstants;
import org.apache.asterix.external.util.aws.s3.S3Constants;
import org.apache.asterix.external.util.aws.s3.S3Utils;
import org.apache.asterix.external.util.azure.AzureConstants;
import org.apache.asterix.external.util.azure.datalake.DatalakeUtils;
import org.apache.asterix.external.util.google.GCSConstants;
import org.apache.asterix.external.util.google.GCSUtils;
import org.junit.Test;

/**
 * The catalog's FileIO takes from the collection only the keys {@link IcebergUtils#filterCatalogProperties} carries
 * over. A key a client builder reads but the filter drops leaves that client running on its default, silently: a
 * dropped {@code pathStyleAddressing} sends requests to {@code <bucket>.<host>}, which fails with UnknownHostException
 * on an S3-compatible store reached by host name.
 *
 * <p>The {@code ...ReceivesEveryKeyItReads} tests run each storage's client builder, record every key it asks for, and
 * check that the filter carries each of them, so a key added to a builder later is caught here without anyone listing
 * it.
 */
public class IcebergFileIoClientParamsTest {

    /** What the catalog's FileIO receives of the collection's own keys, given the collection's configuration. */
    private static Map<String, String> fileIoClientConfiguration(Map<String, String> collectionConfiguration) {
        return IcebergUtils.filterCollectionProperties(IcebergUtils.filterCatalogProperties(collectionConfiguration));
    }

    private static void assertEveryKeyReachesFileIo(String reader, Set<String> asked) {
        assertFalse(reader + " read no keys: the recording map is not seeing its lookups", asked.isEmpty());
        Set<String> dropped = new TreeSet<>();
        for (String key : asked) {
            Map<String, String> configuration = new HashMap<>();
            configuration.put(key, "value");
            if (!"value".equals(fileIoClientConfiguration(configuration).get(key))) {
                dropped.add(key);
            }
        }
        assertTrue(reader + " reads " + dropped + ", which the catalog's FileIO never receives; add them to "
                + "IcebergConstants.clientParams", dropped.isEmpty());
    }

    @Test
    public void s3ClientReceivesEveryKeyItReads() throws Exception {
        RecordingMap configuration = new RecordingMap(Map.of(AwsConstants.REGION_FIELD_NAME, "us-east-1",
                AwsConstants.SERVICE_END_POINT_FIELD_NAME, "http://storage:7070", AwsConstants.ACCESS_KEY_ID_FIELD_NAME,
                "access", AwsConstants.SECRET_ACCESS_KEY_FIELD_NAME, "secret"));
        S3Utils.buildClient(null, configuration);
        // the keys this change is about must be among what the builder reads, or the check below proves nothing
        assertTrue(configuration.asked()
                .containsAll(Set.of(S3Constants.PATH_STYLE_ADDRESSING_FIELD_NAME,
                        S3Constants.CHECKSUM_BEHAVIOR_FIELD_NAME, ExternalDataConstants.DISABLE_SSL_VERIFY_FIELD_NAME,
                        ExternalDataConstants.CERTIFICATES_FIELD_NAME)));
        assertEveryKeyReachesFileIo("S3Utils.buildClient", configuration.asked());
    }

    @Test
    public void gcsClientReceivesEveryKeyItReads() throws Exception {
        RecordingMap configuration = new RecordingMap(Map.of(GCSConstants.ENDPOINT_FIELD_NAME, "http://storage:4443"));
        GCSUtils.buildClient(null, configuration);
        assertTrue(configuration.asked().contains(ExternalDataConstants.DISABLE_SSL_VERIFY_FIELD_NAME));
        assertEveryKeyReachesFileIo("GCSUtils.buildClient", configuration.asked());
    }

    /**
     * Shows only that the Azure keys are carried. Nothing applies them yet: upstream's ADLSFileIO builds its own
     * client from the adls.* properties, which have no SSL settings, and DatalakeUtils.setIcebergAdlsAuthParams builds
     * this client only to read its account URL.
     */
    @Test
    public void azureClientReceivesEveryKeyItReads() throws Exception {
        RecordingMap configuration = new RecordingMap(
                Map.of(AzureConstants.ACCOUNT_NAME_FIELD_NAME, "account", AzureConstants.ACCOUNT_KEY_FIELD_NAME, "a2V5",
                        AzureConstants.ENDPOINT_FIELD_NAME, "http://storage:10000/account"));
        DatalakeUtils.buildClient(null, configuration);
        assertTrue(configuration.asked().contains(ExternalDataConstants.DISABLE_SSL_VERIFY_FIELD_NAME));
        assertEveryKeyReachesFileIo("DatalakeUtils.buildClient", configuration.asked());
    }

    /** The values arrive unchanged, and nothing outside the client keys comes along. */
    @Test
    public void clientSettingsArriveWithTheirValues() {
        Map<String, String> collection = new HashMap<>();
        collection.put(AwsConstants.SERVICE_END_POINT_FIELD_NAME, "http://storage:7070");
        collection.put(S3Constants.PATH_STYLE_ADDRESSING_FIELD_NAME, "true");
        collection.put(ExternalDataConstants.DISABLE_SSL_VERIFY_FIELD_NAME, "false");
        collection.put(ExternalDataConstants.CERTIFICATES_FIELD_NAME, "-----BEGIN CERTIFICATE-----");
        collection.put(S3Constants.CHECKSUM_BEHAVIOR_FIELD_NAME, "WHEN_REQUIRED");
        collection.put(ExternalDataConstants.KEY_FORMAT, "parquet");
        Map<String, String> expected = new HashMap<>(collection);
        expected.remove(ExternalDataConstants.KEY_FORMAT);
        assertEquals(expected, fileIoClientConfiguration(collection));
    }

    /** A catalog's own setting of the same name stays with the catalog: storage gets the collection's. */
    @Test
    public void catalogSettingsNeverReachStorage() {
        Map<String, String> collection = new HashMap<>();
        collection.put(
                IcebergConstants.ICEBERG_CATALOG_PROPERTY_PREFIX_INTERNAL + AwsConstants.SERVICE_END_POINT_FIELD_NAME,
                "http://catalog:19120");
        collection.put(IcebergConstants.ICEBERG_CATALOG_PROPERTY_PREFIX_INTERNAL
                + ExternalDataConstants.DISABLE_SSL_VERIFY_FIELD_NAME, "true");
        collection.put(AwsConstants.SERVICE_END_POINT_FIELD_NAME, "http://storage:7070");
        assertEquals(Map.of(AwsConstants.SERVICE_END_POINT_FIELD_NAME, "http://storage:7070"),
                fileIoClientConfiguration(collection));
    }
}
