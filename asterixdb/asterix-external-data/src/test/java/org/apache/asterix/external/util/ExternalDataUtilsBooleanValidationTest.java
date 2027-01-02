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
package org.apache.asterix.external.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.external.IExternalFilterEvaluator;
import org.apache.asterix.external.input.filter.NoOpExternalFilterEvaluatorFactory;
import org.apache.asterix.external.input.record.reader.abstracts.AbstractExternalInputStreamFactory.IncludeExcludeMatcher;
import org.apache.asterix.external.util.azure.datalake.DatalakeConstants;
import org.apache.asterix.external.util.azure.datalake.DatalakeUtils;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.IAType;
import org.apache.hyracks.api.exceptions.NoOpWarningCollector;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import com.azure.core.http.rest.PagedIterable;
import com.azure.storage.file.datalake.DataLakeFileSystemClient;
import com.azure.storage.file.datalake.DataLakeServiceClient;
import com.azure.storage.file.datalake.models.ListPathsOptions;
import com.azure.storage.file.datalake.models.PathItem;

/**
 * Verifies that boolean external-data WITH-clause options reject non-boolean values instead of silently coercing them
 * to {@code false} via {@code Boolean.parseBoolean}.
 */
public class ExternalDataUtilsBooleanValidationTest {

    private static final ARecordType CLOSED_TYPE = new ARecordType("TestRecord", new String[0], new IAType[0], false);
    private static final String[] INVALID_BOOLEANS = { "ture", "yes", "1", "", " true " };

    @Test
    public void validEmbedFilterValuesAreAccepted() throws CompilationException {
        ExternalDataUtils.validateType(Map.of(), CLOSED_TYPE);
        for (String valid : new String[] { "true", "false", "TrUe", "FaLsE" }) {
            ExternalDataUtils.validateType(Map.of(ExternalDataConstants.KEY_EMBED_FILTER_VALUES, valid), CLOSED_TYPE);
        }
    }

    @Test
    public void invalidEmbedFilterValuesAreRejected() {
        for (String invalid : INVALID_BOOLEANS) {
            try {
                ExternalDataUtils.validateType(Map.of(ExternalDataConstants.KEY_EMBED_FILTER_VALUES, invalid),
                        CLOSED_TYPE);
                fail("Expected CompilationException for embed-filter-values=" + invalid);
            } catch (CompilationException e) {
                assertEquals(ErrorCode.INVALID_PARAM_VALUE_ALLOWED_VALUE.intValue(), e.getErrorCode());
            }
        }
    }

    @Test
    public void invalidDatalakeRecursiveRejectedInValidateProperties() {
        for (String invalid : INVALID_BOOLEANS) {
            Map<String, String> config = new HashMap<>();
            config.put(ExternalDataConstants.KEY_FORMAT, ExternalDataConstants.FORMAT_PARQUET);
            config.put(DatalakeConstants.RECURSIVE_FIELD_NAME, invalid);
            try {
                DatalakeUtils.validateProperties(config, null, NoOpWarningCollector.INSTANCE, null);
                fail("Expected CompilationException for recursive=" + invalid);
            } catch (CompilationException e) {
                assertEquals(ErrorCode.INVALID_PARAM_VALUE_ALLOWED_VALUE.intValue(), e.getErrorCode());
            }
        }
    }

    @Test
    public void invalidDatalakeRecursiveRejectedInListPathItems() throws Exception {
        DataLakeServiceClient client = mock(DataLakeServiceClient.class);
        IncludeExcludeMatcher matcher = new IncludeExcludeMatcher(List.of(), (matchers, path) -> true);
        IExternalFilterEvaluator evaluator =
                NoOpExternalFilterEvaluatorFactory.INSTANCE.create(null, NoOpWarningCollector.INSTANCE);
        for (String invalid : INVALID_BOOLEANS) {
            Map<String, String> config = new HashMap<>();
            config.put(ExternalDataConstants.CONTAINER_NAME_FIELD_NAME, "bucket");
            config.put(DatalakeConstants.RECURSIVE_FIELD_NAME, invalid);
            try {
                DatalakeUtils.listDatalakePathItems(client, config, matcher, NoOpWarningCollector.INSTANCE,
                        new ExternalDataPrefix(config), evaluator);
                fail("Expected CompilationException for recursive=" + invalid);
            } catch (CompilationException e) {
                assertEquals(ErrorCode.INVALID_PARAM_VALUE_ALLOWED_VALUE.intValue(), e.getErrorCode());
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void validAndOmittedDatalakeRecursiveInListPathItems() throws Exception {
        IncludeExcludeMatcher matcher = new IncludeExcludeMatcher(List.of(), (matchers, path) -> true);
        IExternalFilterEvaluator evaluator =
                NoOpExternalFilterEvaluatorFactory.INSTANCE.create(null, NoOpWarningCollector.INSTANCE);

        assertEquals(DatalakeConstants.DEFAULT_RECUSRIVE_VALUE,
                captureRecursiveOption(null, matcher, evaluator).booleanValue());
        assertTrue(captureRecursiveOption("true", matcher, evaluator));
        assertTrue(captureRecursiveOption("TrUe", matcher, evaluator));
        assertFalse(captureRecursiveOption("false", matcher, evaluator));
        assertFalse(captureRecursiveOption("FaLsE", matcher, evaluator));
    }

    @SuppressWarnings("unchecked")
    private static Boolean captureRecursiveOption(String recursiveValue, IncludeExcludeMatcher matcher,
            IExternalFilterEvaluator evaluator) throws Exception {
        DataLakeServiceClient client = mock(DataLakeServiceClient.class);
        DataLakeFileSystemClient fsClient = mock(DataLakeFileSystemClient.class);
        PagedIterable<PathItem> pagedIterable = mock(PagedIterable.class);
        when(client.getFileSystemClient("bucket")).thenReturn(fsClient);
        when(fsClient.listPaths(any(ListPathsOptions.class), isNull())).thenReturn(pagedIterable);
        when(pagedIterable.iterableByPage()).thenReturn(List.of());

        Map<String, String> config = new HashMap<>();
        config.put(ExternalDataConstants.CONTAINER_NAME_FIELD_NAME, "bucket");
        if (recursiveValue != null) {
            config.put(DatalakeConstants.RECURSIVE_FIELD_NAME, recursiveValue);
        }

        DatalakeUtils.listDatalakePathItems(client, config, matcher, NoOpWarningCollector.INSTANCE,
                new ExternalDataPrefix(config), evaluator);

        ArgumentCaptor<ListPathsOptions> captor = ArgumentCaptor.forClass(ListPathsOptions.class);
        verify(fsClient).listPaths(captor.capture(), isNull());
        return captor.getValue().isRecursive();
    }
}
