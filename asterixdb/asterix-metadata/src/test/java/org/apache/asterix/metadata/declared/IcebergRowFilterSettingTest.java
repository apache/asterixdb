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
package org.apache.asterix.metadata.declared;

import java.util.HashMap;
import java.util.Map;

import org.apache.asterix.common.config.CompilerProperties;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * How {@code compiler.iceberg.rowfilter} reaches an external collection's reader configuration: the query's SET value
 * wins over the cluster's, and a collection property of the same name never decides it.
 */
public class IcebergRowFilterSettingTest {

    private static final String KEY = CompilerProperties.COMPILER_ICEBERG_ROWFILTER_KEY;

    @Test
    public void clusterDefaultAppliesWithoutSet() {
        Assert.assertFalse(enabled(null, false, null));
        Assert.assertTrue(enabled(null, true, null));
    }

    @Test
    public void setWinsOverTheClusterDefault() {
        Assert.assertTrue(enabled("true", false, null));
        Assert.assertFalse(enabled("false", true, null));
    }

    @Test
    public void aCollectionPropertyDoesNotDecide() {
        Assert.assertFalse(enabled(null, false, "true"));
        Assert.assertFalse(enabled("false", true, "true"));
        Assert.assertTrue(enabled(null, true, "false"));
    }

    /** Whether the reader configuration turns the row filter on. */
    private static boolean enabled(String setValue, boolean clusterDefault, String collectionProperty) {
        MetadataProvider metadataProvider = Mockito.mock(MetadataProvider.class, Mockito.RETURNS_DEEP_STUBS);
        Map<String, Object> queryConfig = new HashMap<>();
        if (setValue != null) {
            queryConfig.put(KEY, setValue);
        }
        Mockito.when(metadataProvider.getConfig()).thenReturn(queryConfig);
        Mockito.when(metadataProvider.getApplicationContext().getCompilerProperties().isIcebergRowFilterEnabled())
                .thenReturn(clusterDefault);
        Map<String, String> configuration = new HashMap<>();
        if (collectionProperty != null) {
            configuration.put(KEY, collectionProperty);
        }
        DatasetDataSource.setExternalCollectionCompilerProperties(metadataProvider, configuration);
        return Boolean.parseBoolean(configuration.get(KEY));
    }
}
