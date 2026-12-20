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
import static org.apache.asterix.external.util.azure.AzureConstants.ACCOUNT_NAME_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.CLIENT_ID_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.CLIENT_SECRET_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.MANAGED_IDENTITY_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.SHARED_ACCESS_SIGNATURE_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.TENANT_ID_FIELD_NAME;

import java.util.Map;
import java.util.Set;

import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.external.util.ExternalDataUtils;

import com.azure.core.exception.HttpResponseException;

/** What the Azure Blob Storage and Data Lake access checks have in common. */
final class AzureAccess {

    private static final String[] CREDENTIAL_FIELDS =
            { ACCOUNT_NAME_FIELD_NAME, ACCOUNT_KEY_FIELD_NAME, SHARED_ACCESS_SIGNATURE_FIELD_NAME,
                    MANAGED_IDENTITY_FIELD_NAME, CLIENT_ID_FIELD_NAME, CLIENT_SECRET_FIELD_NAME, TENANT_ID_FIELD_NAME };

    // 403s that mean the caller was identified and then refused. AuthenticationFailed, which a wrong key or a
    // tampered signature gets, is a 403 too and must stay out of this set.
    private static final Set<String> PERMISSION_ERRORS =
            Set.of("AuthorizationFailure", "AuthorizationPermissionMismatch", "AuthorizationResourceTypeMismatch",
                    "AuthorizationServiceMismatch", "InsufficientAccountPermissions");

    private AzureAccess() {
    }

    // decided as the client builders decide it, for whom an authentication flag set to false provides nothing
    static boolean isAnonymous(Map<String, String> configuration) throws CompilationException {
        return ExternalDataUtils.getFirstProvided(configuration, CREDENTIAL_FIELDS).isEmpty();
    }

    /**
     * A signature issued for one container or object carries the signed resource ({@code sr}). The service rejects
     * it for anything above that resource as if it were malformed, so the listing of containers would report valid
     * credentials as rejected.
     */
    static boolean isResourceScopedSignature(Map<String, String> configuration) {
        String signature = configuration.get(SHARED_ACCESS_SIGNATURE_FIELD_NAME);
        if (signature == null) {
            return false;
        }
        String query = signature.startsWith("?") ? signature.substring(1) : signature;
        for (String parameter : query.split("&")) {
            if (parameter.startsWith("sr=")) {
                return true;
            }
        }
        return false;
    }

    static boolean isServiceResponse(Throwable failure) {
        return failure instanceof HttpResponseException && ((HttpResponseException) failure).getResponse() != null;
    }

    static boolean isPermissionDenied(int statusCode, String errorCode) {
        return statusCode == 403 && errorCode != null && PERMISSION_ERRORS.contains(errorCode);
    }
}
