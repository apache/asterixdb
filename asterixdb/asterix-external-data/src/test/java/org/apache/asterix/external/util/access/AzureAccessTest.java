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
package org.apache.asterix.external.util.access;

import static org.apache.asterix.external.util.azure.AzureConstants.ACCOUNT_KEY_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.ENDPOINT_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.MANAGED_IDENTITY_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.SHARED_ACCESS_SIGNATURE_FIELD_NAME;

import java.util.Map;

import org.junit.Assert;
import org.junit.Test;

public class AzureAccessTest {

    @Test
    public void endpointAloneIsAnonymous() throws Exception {
        Assert.assertTrue(AzureAccess.isAnonymous(Map.of(ENDPOINT_FIELD_NAME, "https://a.blob.core.windows.net")));
        Assert.assertFalse(AzureAccess.isAnonymous(Map.of(ACCOUNT_KEY_FIELD_NAME, "key")));
    }

    @Test
    public void managedIdentityTurnedOffIsAnonymous() throws Exception {
        Assert.assertTrue(AzureAccess.isAnonymous(Map.of(MANAGED_IDENTITY_FIELD_NAME, "false")));
        Assert.assertFalse(AzureAccess.isAnonymous(Map.of(MANAGED_IDENTITY_FIELD_NAME, "true")));
    }

    @Test
    public void signatureForOneResourceCannotListContainers() {
        Assert.assertTrue(AzureAccess.isResourceScopedSignature(
                Map.of(SHARED_ACCESS_SIGNATURE_FIELD_NAME, "?sv=2022-11-02&sr=c&sp=rl&sig=abc")));
        Assert.assertTrue(AzureAccess.isResourceScopedSignature(
                Map.of(SHARED_ACCESS_SIGNATURE_FIELD_NAME, "sr=b&sv=2022-11-02&sp=r&sig=abc")));
        // an account signature names resource types (srt), not a resource
        Assert.assertFalse(AzureAccess.isResourceScopedSignature(
                Map.of(SHARED_ACCESS_SIGNATURE_FIELD_NAME, "sv=2022-11-02&ss=b&srt=sco&sp=rl&sig=abc")));
        Assert.assertFalse(AzureAccess.isResourceScopedSignature(Map.of(ACCOUNT_KEY_FIELD_NAME, "key")));
    }

    @Test
    public void rejectedCredentialsAreNotPermissionDenied() {
        Assert.assertTrue(AzureAccess.isPermissionDenied(403, "AuthorizationPermissionMismatch"));
        Assert.assertTrue(AzureAccess.isPermissionDenied(403, "AuthorizationFailure"));
        Assert.assertFalse(AzureAccess.isPermissionDenied(403, "AuthenticationFailed"));
        Assert.assertFalse(AzureAccess.isPermissionDenied(403, null));
        Assert.assertFalse(AzureAccess.isPermissionDenied(404, "ContainerNotFound"));
    }
}
