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
package org.apache.asterix.metadata.bootstrap;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.apache.asterix.metadata.api.IMetadataIndex;
import org.junit.Test;

public class MetadataIndexesProviderTest {

    @Test
    public void onlyIndexesAddedLaterAreCreatableInExistingCatalog() {
        for (boolean usingDatabase : new boolean[] { false, true }) {
            MetadataIndexesProvider provider = new MetadataIndexesProvider(usingDatabase);
            assertAddedLater(provider);
            assertFalse(provider.isCreatableInExistingCatalog(provider.getDatasetEntity().getIndex()));
        }
    }

    @Test
    public void anExtensionAddsToTheIndexesButCannotDropThem() {
        MetadataIndexesProvider provider = new MetadataIndexesProvider(true) {
            @Override
            protected boolean isExtensionIndexCreatableInExistingCatalog(IMetadataIndex index) {
                return index == getDatasetEntity().getIndex();
            }
        };
        assertAddedLater(provider);
        assertTrue(provider.isCreatableInExistingCatalog(provider.getDatasetEntity().getIndex()));
        assertFalse(provider.isCreatableInExistingCatalog(provider.getIndexEntity().getIndex()));
    }

    private static void assertAddedLater(MetadataIndexesProvider provider) {
        assertTrue(provider.isCreatableInExistingCatalog(provider.getSynonymEntity().getIndex()));
        assertTrue(provider.isCreatableInExistingCatalog(provider.getFullTextConfigEntity().getIndex()));
        assertTrue(provider.isCreatableInExistingCatalog(provider.getFullTextFilterEntity().getIndex()));
        assertTrue(provider.isCreatableInExistingCatalog(provider.getCatalogEntity().getIndex()));
        assertTrue(provider.isCreatableInExistingCatalog(provider.getCRSEntity().getIndex()));
    }
}
