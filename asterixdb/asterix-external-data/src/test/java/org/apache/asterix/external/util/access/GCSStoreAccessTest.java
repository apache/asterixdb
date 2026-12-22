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

import static org.apache.asterix.external.util.google.GCSConstants.APPLICATION_DEFAULT_CREDENTIALS_FIELD_NAME;
import static org.apache.asterix.external.util.google.GCSConstants.ENDPOINT_FIELD_NAME;
import static org.apache.asterix.external.util.google.GCSConstants.JSON_CREDENTIALS_FIELD_NAME;

import java.util.Map;

import org.junit.Assert;
import org.junit.Test;

public class GCSStoreAccessTest {

    @Test
    public void endpointAloneIsAnonymous() throws Exception {
        Assert.assertTrue(GCSStoreAccess.isAnonymous(Map.of(ENDPOINT_FIELD_NAME, "http://localhost:4443")));
        Assert.assertFalse(GCSStoreAccess.isAnonymous(Map.of(JSON_CREDENTIALS_FIELD_NAME, "{}")));
    }

    @Test
    public void defaultCredentialsTurnedOffIsAnonymous() throws Exception {
        Assert.assertTrue(GCSStoreAccess.isAnonymous(Map.of(APPLICATION_DEFAULT_CREDENTIALS_FIELD_NAME, "false")));
        Assert.assertFalse(GCSStoreAccess.isAnonymous(Map.of(APPLICATION_DEFAULT_CREDENTIALS_FIELD_NAME, "true")));
    }
}
