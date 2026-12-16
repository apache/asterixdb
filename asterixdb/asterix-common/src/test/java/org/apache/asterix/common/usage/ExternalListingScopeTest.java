/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 *
 */
package org.apache.asterix.common.usage;

import java.util.List;

import org.junit.Assert;
import org.junit.Test;

public class ExternalListingScopeTest {

    @Test
    public void recordingOutsideAnyScopeDoesNothing() {
        ExternalListingScope.listRequest();
        ExternalListingScope.listed(3);
        ExternalListingScope.filtered(ListingFilterReason.NOT_A_FILE);
        StatementUsage usage = new StatementUsage();
        try (ExternalListingScope scope = ExternalListingScope.open(usage, "S3")) {
            // nothing recorded before the scope opened reaches it
        }
        Assert.assertEquals(0, usage.getListedFiles());
        Assert.assertEquals(0, usage.getFilteredFiles());
        Assert.assertEquals(0, usage.getListRequests());
    }

    @Test
    public void aScopeRecordsUnderItsStoreInLowerCase() {
        StatementUsage usage = new StatementUsage();
        try (ExternalListingScope scope = ExternalListingScope.open(usage, "AzureBlob")) {
            ExternalListingScope.listRequest();
            ExternalListingScope.listed(4);
            ExternalListingScope.filtered(ListingFilterReason.INCLUDE_EXCLUDE);
        }
        ExternalListingScope.listed(100);
        Assert.assertEquals(1, usage.getListings().size());
        StoreListing listing = usage.getListings().get("azureblob");
        Assert.assertEquals(4, listing.getListedFiles());
        Assert.assertEquals(1, listing.getFilteredFiles(ListingFilterReason.INCLUDE_EXCLUDE));
        Assert.assertEquals(1, listing.getListRequests());
    }

    @Test
    public void closingANestedScopeRestoresTheOuterOne() {
        StatementUsage outer = new StatementUsage();
        StatementUsage inner = new StatementUsage();
        try (ExternalListingScope s3 = ExternalListingScope.open(outer, "s3")) {
            ExternalListingScope.listed(1);
            try (ExternalListingScope gcs = ExternalListingScope.open(inner, "gcs")) {
                ExternalListingScope.listed(10);
                try (ExternalListingScope none = ExternalListingScope.open(null, "hdfs")) {
                    ExternalListingScope.listed(1000);
                }
                ExternalListingScope.listed(10);
            }
            ExternalListingScope.listed(1);
        }
        ExternalListingScope.listed(100);
        Assert.assertEquals(2, outer.getListings().get("s3").getListedFiles());
        Assert.assertEquals(20, inner.getListings().get("gcs").getListedFiles());
        Assert.assertEquals(2, outer.getListedFiles());
        Assert.assertEquals(20, inner.getListedFiles());
    }

    @Test
    public void closingTwiceDoesNotCloseTheOuterScope() {
        StatementUsage usage = new StatementUsage();
        try (ExternalListingScope outer = ExternalListingScope.open(usage, "s3")) {
            ExternalListingScope inner = ExternalListingScope.open(usage, "gcs");
            inner.close();
            inner.close();
            ExternalListingScope.listed(1);
        }
        Assert.assertEquals(1, usage.getListings().get("s3").getListedFiles());
        Assert.assertFalse(usage.getListings().containsKey("gcs"));
    }

    @Test
    public void aStoreIsEnteredOnlyWhenSomethingIsRecordedForIt() {
        StatementUsage usage = new StatementUsage();
        // an adapter opened under a generic name that resolves to the store it really lists
        try (ExternalListingScope adapter = ExternalListingScope.open(usage, "generic")) {
            try (ExternalListingScope store = ExternalListingScope.openStore("S3")) {
                ExternalListingScope.listRequest();
                ExternalListingScope.listed(2);
            }
        }
        Assert.assertEquals(1, usage.getListings().size());
        Assert.assertEquals(2, usage.getListings().get("s3").getListedFiles());
        try (ExternalListingScope empty = ExternalListingScope.open(usage, "gcs")) {
            // a source that lists nothing
        }
        Assert.assertFalse(usage.getListings().containsKey("gcs"));
        // outside any scope, a store scope records nothing
        try (ExternalListingScope orphan = ExternalListingScope.openStore("hdfs")) {
            ExternalListingScope.listed(7);
        }
        Assert.assertEquals(2, usage.getListedFiles());
    }

    @Test
    public void aNamedSourceIsRecordedUnderItselfAndItsStore() {
        StatementUsage usage = new StatementUsage();
        try (ExternalListingScope adapter = ExternalListingScope.open(usage, "generic")) {
            try (ExternalListingScope first = ExternalListingScope.openSource("S3", "linkA", "db", "sc", "one")) {
                ExternalListingScope.listRequest();
                ExternalListingScope.listed(5);
                ExternalListingScope.filtered(ListingFilterReason.PATH_FILTER);
            }
            try (ExternalListingScope second = ExternalListingScope.openSource("s3", "linkB", "db", "sc", "two")) {
                ExternalListingScope.listed(3);
            }
            try (ExternalListingScope unnamed = ExternalListingScope.openStore("gcs")) {
                ExternalListingScope.listed(2);
            }
        }
        // the store totals include every source, named or not
        Assert.assertEquals(8, usage.getListings().get("s3").getListedFiles());
        Assert.assertEquals(2, usage.getListings().get("gcs").getListedFiles());
        Assert.assertFalse(usage.getListings().containsKey("generic"));
        Assert.assertEquals(2, usage.getSourceListings().size());
        StoreListing one = usage.getSourceListings().get(new ListingSource("s3", List.of("linkA", "db", "sc", "one")));
        Assert.assertEquals(5, one.getListedFiles());
        Assert.assertEquals(1, one.getFilteredFiles(ListingFilterReason.PATH_FILTER));
        Assert.assertEquals(1, one.getListRequests());
        StoreListing two = usage.getSourceListings().get(new ListingSource("s3", List.of("linkB", "db", "sc", "two")));
        Assert.assertEquals(3, two.getListedFiles());
        Assert.assertEquals(0, two.getListRequests());
    }

    @Test
    public void aScopeIsBoundToItsThread() throws InterruptedException {
        StatementUsage usage = new StatementUsage();
        try (ExternalListingScope scope = ExternalListingScope.open(usage, "s3")) {
            Thread other = new Thread(() -> ExternalListingScope.listed(5));
            other.start();
            other.join();
        }
        Assert.assertEquals(0, usage.getListedFiles());
    }
}
