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
package org.apache.asterix.external.util.aws.iceberg.glue;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.external.util.ExternalDataConstants;
import org.apache.asterix.external.util.RecordingMap;
import org.apache.asterix.external.util.aws.AwsConstants;
import org.apache.asterix.external.util.aws.AwsUtils;
import org.apache.asterix.external.util.aws.AwsUtils.CloseableAwsClients;
import org.junit.Test;

/**
 * The Glue catalog client honours the same SSL settings as the S3 client: {@code disableSslVerify} and
 * {@code certificates}.
 */
public class GlueClientSslSettingsTest {

    private static Map<String, String> catalog() {
        Map<String, String> catalog = new HashMap<>();
        catalog.put(AwsConstants.REGION_FIELD_NAME, "us-east-1");
        catalog.put(AwsConstants.SERVICE_END_POINT_FIELD_NAME, "https://glue:4566");
        catalog.put(AwsConstants.ACCESS_KEY_ID_FIELD_NAME, "access");
        catalog.put(AwsConstants.SECRET_ACCESS_KEY_FIELD_NAME, "secret");
        return catalog;
    }

    @Test
    public void glueClientReadsTheSslSettings() throws Exception {
        RecordingMap configuration = new RecordingMap(catalog());
        GlueUtils.buildClient(null, configuration).getConsumingClient().close();
        assertTrue(configuration.asked().toString(),
                configuration.asked().containsAll(Set.of(ExternalDataConstants.DISABLE_SSL_VERIFY_FIELD_NAME,
                        ExternalDataConstants.CERTIFICATES_FIELD_NAME)));
    }

    /** Without SSL settings the Glue client keeps the SDK's own HTTP client. */
    @Test
    public void glueClientKeepsTheDefaultHttpClient() throws Exception {
        CloseableAwsClients clients = GlueUtils.buildClient(null, catalog());
        try {
            assertNull(clients.getHttpClient());
        } finally {
            AwsUtils.closeClients(clients);
        }
    }

    /** disableSslVerify gives the Glue client our HTTP client, registered so that closeClients closes it. */
    @Test
    public void glueClientGetsAnHttpClientWithSslVerificationDisabled() throws Exception {
        Map<String, String> configuration = catalog();
        configuration.put(ExternalDataConstants.DISABLE_SSL_VERIFY_FIELD_NAME, "true");
        CloseableAwsClients clients = GlueUtils.buildClient(null, configuration);
        try {
            assertNotNull(clients.getHttpClient());
        } finally {
            AwsUtils.closeClients(clients);
        }
    }

    /** The certificates are really used: ones that cannot be parsed fail the build, as they do for S3. */
    @Test
    public void glueClientUsesTheCertificates() {
        Map<String, String> configuration = catalog();
        configuration.put(ExternalDataConstants.CERTIFICATES_FIELD_NAME,
                "-----BEGIN CERTIFICATE-----\nnot a certificate\n-----END CERTIFICATE-----");
        assertThrows(CompilationException.class, () -> GlueUtils.buildClient(null, configuration));
    }
}
