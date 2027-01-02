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

import org.apache.asterix.cloud.clients.ICloudGuardian;
import org.junit.Test;

import com.azure.storage.blob.BlobServiceClientBuilder;

public class AzBlobStorageCloudClientCloseTest {

    /** A COPY TO sink builds its client from given service clients, and closes it when the job ends. */
    @Test
    public void clientBuiltFromServiceClientsCloses() {
        BlobServiceClientBuilder builder = new BlobServiceClientBuilder().endpoint("http://127.0.0.1:1/account");
        AzBlobStorageCloudClient client =
                new AzBlobStorageCloudClient(new AzBlobStorageClientConfig("http://127.0.0.1:1", "", 0, "c", 64),
                        builder.buildClient(), builder.buildAsyncClient(), ICloudGuardian.NoOpCloudGuardian.INSTANCE);
        client.close();
    }
}
