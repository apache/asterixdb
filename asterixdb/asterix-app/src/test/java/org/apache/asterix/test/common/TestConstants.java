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
package org.apache.asterix.test.common;

import java.util.Set;
import java.util.regex.Pattern;

public class TestConstants {
    // placeholders used to pass additional external properties in the external file, this might not be passed, in such cases, remove them from statement
    private static final Set<String> EXTERNAL_PLACEHOLDERS =
            Set.of("%additionalProperties%", "%additional_Properties%");
    public static final Pattern REMOVE_PLACEHOLDERS_PATTERN =
            Pattern.compile("(" + String.join("|", EXTERNAL_PLACEHOLDERS) + ")", Pattern.MULTILINE);

    // AWS S3 constants and placeholders
    public static final String S3_ACCESS_KEY_ID_PLACEHOLDER = "%accessKeyId%";
    public static final String S3_ACCESS_KEY_ID_DEFAULT = "dummyAccessKey";
    public static final String S3_SECRET_ACCESS_KEY_PLACEHOLDER = "%secretAccessKey%";
    public static final String S3_SECRET_ACCESS_KEY_DEFAULT = "dummySecretKey";
    public static final String S3_REGION_PLACEHOLDER = "%region%";
    public static final String S3_REGION_DEFAULT = "us-west-2";
    public static final String S3_SERVICE_ENDPOINT_PLACEHOLDER = "%serviceEndpoint%";
    public static final String S3_SERVICE_ENDPOINT_DEFAULT = "http://127.0.0.1:8001";
    public static final String S3_API_CERTIFICATES_PLACEHOLDER = "%apiCertificates%";
    public static final String S3_DDL_CERTIFICATES_PLACEHOLDER = "%ddlCertificates%";
    public static final String S3_HTTP_CERTIFICATES_PLACEHOLDER = "%httpCertificates%";
    public static final String S3_SERVICE_ENDPOINT_KEY = "s3mockEndpoint";
    public static final String S3_TEMPLATE = "(\"accessKeyId\"=\"" + S3_ACCESS_KEY_ID_DEFAULT + "\"),\n"
            + "(\"secretAccessKey\"=\"" + S3_SECRET_ACCESS_KEY_DEFAULT + "\"),\n" + "(\"region\"=\""
            + S3_REGION_PLACEHOLDER + "\"),\n" + "(\"serviceEndpoint\"=\"" + S3_SERVICE_ENDPOINT_PLACEHOLDER + "\")";
    public static final String S3_TEMPLATE_DEFAULT = "(\"accessKeyId\"=\"" + S3_ACCESS_KEY_ID_DEFAULT + "\"),\n"
            + "(\"secretAccessKey\"=\"" + S3_SECRET_ACCESS_KEY_DEFAULT + "\"),\n" + "(\"region\"=\"" + S3_REGION_DEFAULT
            + "\"),\n" + "(\"serviceEndpoint\"=\"" + S3_SERVICE_ENDPOINT_DEFAULT + "\")";
    public static final String S3_TEMPLATE_DEFAULT_NO_PARENTHESES_WITH_COLONS =
            "\"accessKeyId\":\"" + S3_ACCESS_KEY_ID_DEFAULT + "\",\n" + "\"secretAccessKey\":\""
                    + S3_SECRET_ACCESS_KEY_DEFAULT + "\",\n" + "\"region\":\"" + S3_REGION_DEFAULT + "\",\n"
                    + "\"serviceEndpoint\":\"" + S3_SERVICE_ENDPOINT_DEFAULT + "\"";

    // Azure blob storage constants and placeholders
    public static class Azure {
        // account name
        public static final String ACCOUNT_NAME_PLACEHOLDER = "%azure-accountname%";
        public static final String AZURITE_ACCOUNT_NAME_DEFAULT = "devstoreaccount1";
        public static final int AZURITE_PORT = 15055;
        public static final String AZURITE_ENDPOINT =
                "http://127.0.0.1:" + AZURITE_PORT + "/" + AZURITE_ACCOUNT_NAME_DEFAULT;
        // account key
        public static final String ACCOUNT_KEY_PLACEHOLDER = "%azure-accountkey%";
        public static final String AZURITE_ACCOUNT_KEY_DEFAULT =
                "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

        // SAS token: this is generated and assigned at runtime at the start of the test
        public static final String SAS_TOKEN_PLACEHOLDER = "%azure-sas%";
        public static String sasToken = "";

        // blob endpoint
        public static final String BLOB_ENDPOINT_PLACEHOLDER = "%azure-endpoint%";
        public static String BLOB_ENDPOINT_DEFAULT = AZURITE_ENDPOINT;

        public static final String CLIENT_ID_PLACEHOLDER = "%azure-clientid%";
        public static final String CLIENT_ID_DEFAULT = "myClientId";

        public static final String CLIENT_SECRET_PLACEHOLDER = "%azure-clientsecret%";
        public static final String CLIENT_SECRET_DEFAULT = "myClientSecret";

        public static final String TENANT_ID_PLACEHOLDER = "%azure-tenantid%";
        public static final String TENANT_ID_DEFAULT = "myTenantId";

        // azure template and default template
        public static final String TEMPLATE = "(\"accountName\"=\"" + AZURITE_ACCOUNT_NAME_DEFAULT + "\"),\n"
                + "(\"accountKey\"=\"" + AZURITE_ACCOUNT_KEY_DEFAULT + "\"),\n" + "(\"endpoint\"=\""
                + BLOB_ENDPOINT_PLACEHOLDER + "\"),\n" + "(\"disableSslVerify\"=\"true\")";
        public static final String TEMPLATE_DEFAULT = TEMPLATE;
        public static final String TEMPLATE_DEFAULT_NO_PARENTHESES_WITH_COLONS = "\"accountName\":\""
                + AZURITE_ACCOUNT_NAME_DEFAULT + "\",\n" + "\"accountKey\":\"" + AZURITE_ACCOUNT_KEY_DEFAULT + "\",\n"
                + "\"endpoint\":\"" + BLOB_ENDPOINT_PLACEHOLDER + "\",\n" + "\"disableSslVerify\":\"true\"";
    }

    public static class HDFS {
        public static final String HDFS_AUTHENTICATION_DEFAULT = "kerberos";
        public static final String KERBEROS_PRINCIPAL_DEFAULT = "hdfsuser@EXAMPLE.COM";
        public static final String KERBEROS_PASSWORD_DEFAULT = "hdfspassword";
        public static final String KERBEROS_REALM_DEFAULT = "EXAMPLE.COM";
        public static final String KERBEROS_KDC_DEFAULT = "localhost:8800";
        public static final String HDFS_ENDPOINT_DEFAULT = "hdfs://localhost:31888";

        public static final String HDFS_TEMPLATE_DEFAULT = "(\"hdfs\"=\"" + HDFS_ENDPOINT_DEFAULT + "\")";
        public static final String HDFS_TEMPLATE_DEFAULT_NO_PARENTHESES_WITH_COLONS =
                "\"hdfs\":\"" + HDFS_ENDPOINT_DEFAULT + "\"";
    }

    public static class Iceberg {
        public static final String NESSIE_SERVER_URI_PLACEHOLDER = "%NESSIE_SERVER_URI%";
        public static final String SNAPSHOT_1_SNAPSHOT_ID_PLACEHOLDER = "%SNAPSHOT_1_SNAPSHOT_ID%";
        public static final String SNAPSHOT_1_TIMESTAMP_LONG_PLACEHOLDER = "%SNAPSHOT_1_TIMESTAMP_LONG_PLACEHOLDER%";
        public static final String SNAPSHOT_2_TIMESTAMP_DATETIME_PLACEHOLDER =
                "%SNAPSHOT_2_TIMESTAMP_DATETIME_PLACEHOLDER%";
        public static final String SNAPSHOT_3_TIMESTAMP_DATE_PLACEHOLDER = "%SNAPSHOT_3_TIMESTAMP_DATE_PLACEHOLDER%";
        public static final String NO_SCHEMA_ID_SNAPSHOT_1_ID_PLACEHOLDER = "%NO_SCHEMA_ID_SNAPSHOT_1_ID%";
        public static final String RENAMED_VARIANT_PRE_RENAME_SNAPSHOT_ID_PLACEHOLDER =
                "%RENAMED_VARIANT_PRE_RENAME_SNAPSHOT_ID%";
        public static final String REQUESTED_FIELDS_EVOLVED_SNAPSHOT_1_ID_PLACEHOLDER =
                "%REQUESTED_FIELDS_EVOLVED_SNAPSHOT_1_ID%";
        public static long snapshot1SnapshotIdValue;
        public static long snapshot1TimestampLongValue;
        public static String snapshot2TimestampDatetimeValue;
        public static String snapshot3TimestampDateValue;
        public static long noSchemaIdSnapshot1IdValue;
        public static long requestedFieldsEvolvedSnapshot1IdValue;
        public static long renamedVariantPreRenameSnapshotIdValue;
    }
}
