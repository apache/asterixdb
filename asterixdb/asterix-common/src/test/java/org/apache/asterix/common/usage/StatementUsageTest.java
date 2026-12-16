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

import java.util.EnumSet;
import java.util.List;

import org.apache.asterix.common.usage.QueryOptimizer.RboReason;
import org.junit.Assert;
import org.junit.Test;

public class StatementUsageTest {

    @Test
    public void aStatementNothingPlannedHasNoOptimizer() {
        StatementUsage usage = new StatementUsage();
        Assert.assertNull(usage.getOptimizer());
        Assert.assertNull(usage.getRboReason());
        Assert.assertTrue(usage.getFeatures().isEmpty());
        Assert.assertEquals(StatementUsage.UNKNOWN, usage.getDocuments());
    }

    @Test
    public void aStatementPlannedOnlyByCboIsCbo() {
        StatementUsage usage = new StatementUsage();
        usage.recordCbo();
        usage.recordCbo();
        Assert.assertEquals(QueryOptimizer.CBO, usage.getOptimizer());
        Assert.assertNull(usage.getRboReason());
    }

    @Test
    public void anyPartLeftToRboMakesTheStatementRbo() {
        StatementUsage usage = new StatementUsage();
        usage.recordCbo();
        usage.recordRbo(RboReason.OTHER);
        usage.recordCbo();
        Assert.assertEquals(QueryOptimizer.RBO, usage.getOptimizer());
        Assert.assertEquals(RboReason.OTHER, usage.getRboReason());
    }

    @Test
    public void theMostSignificantReasonWins() {
        StatementUsage usage = new StatementUsage();
        usage.recordRbo(RboReason.TOO_MANY_JOINS);
        usage.recordRbo(RboReason.MISSING_SAMPLES);
        usage.recordRbo(RboReason.OTHER);
        Assert.assertEquals(RboReason.MISSING_SAMPLES, usage.getRboReason());
    }

    @Test
    public void eachFeatureIsMarkedOnce() {
        StatementUsage usage = new StatementUsage();
        usage.mark(QueryFeature.VECTOR_SEARCH);
        usage.mark(QueryFeature.CLUSTER_BY);
        usage.mark(QueryFeature.VECTOR_SEARCH);
        Assert.assertEquals(EnumSet.of(QueryFeature.CLUSTER_BY, QueryFeature.VECTOR_SEARCH), usage.getFeatures());
    }

    @Test
    public void aCachedPlanRecordsWhatCompilingItRecordedButNotItsDocuments() {
        StatementUsage compiled = new StatementUsage();
        compiled.mark(QueryFeature.PYTHON_UDF);
        compiled.recordRbo(RboReason.MISSING_SAMPLES);
        compiled.setDocuments(42);
        StatementUsage cached = compiled.compiledCopy();
        Assert.assertEquals(StatementUsage.UNKNOWN, cached.getDocuments());

        StatementUsage reused = new StatementUsage();
        reused.mark(QueryFeature.ADVISE);
        reused.addCompiled(cached);
        Assert.assertEquals(EnumSet.of(QueryFeature.ADVISE, QueryFeature.PYTHON_UDF), reused.getFeatures());
        Assert.assertEquals(QueryOptimizer.RBO, reused.getOptimizer());
        Assert.assertEquals(RboReason.MISSING_SAMPLES, reused.getRboReason());
    }

    @Test
    public void listingIsCountedByStoreAndInTotal() {
        StatementUsage usage = new StatementUsage();
        try (ExternalListingScope scope = ExternalListingScope.open(usage, "S3")) {
            ExternalListingScope.listRequest();
            ExternalListingScope.listed(3);
            ExternalListingScope.listRequest();
            ExternalListingScope.listed(2);
            ExternalListingScope.filtered(ListingFilterReason.NOT_A_FILE);
            ExternalListingScope.filtered(ListingFilterReason.PATH_FILTER);
            ExternalListingScope.filtered(ListingFilterReason.PATH_FILTER);
        }
        try (ExternalListingScope scope = ExternalListingScope.open(usage, "gcs")) {
            ExternalListingScope.listRequest();
            ExternalListingScope.listed(4);
            ExternalListingScope.filtered(ListingFilterReason.INCLUDE_EXCLUDE);
        }
        Assert.assertEquals(List.of("gcs", "s3"), List.copyOf(usage.getListings().keySet()));
        StoreListing s3 = usage.getListings().get("s3");
        Assert.assertEquals(5, s3.getListedFiles());
        Assert.assertEquals(3, s3.getFilteredFiles());
        Assert.assertEquals(1, s3.getFilteredFiles(ListingFilterReason.NOT_A_FILE));
        Assert.assertEquals(0, s3.getFilteredFiles(ListingFilterReason.INCLUDE_EXCLUDE));
        Assert.assertEquals(2, s3.getFilteredFiles(ListingFilterReason.PATH_FILTER));
        Assert.assertEquals(2, s3.getListRequests());
        Assert.assertEquals(9, usage.getListedFiles());
        Assert.assertEquals(4, usage.getFilteredFiles());
        Assert.assertEquals(1, usage.getFilteredFiles(ListingFilterReason.INCLUDE_EXCLUDE));
        Assert.assertEquals(2, usage.getFilteredFiles(ListingFilterReason.PATH_FILTER));
        Assert.assertEquals(3, usage.getListRequests());
    }

    @Test
    public void aCachedPlanListsNothing() {
        StatementUsage compiled = new StatementUsage();
        try (ExternalListingScope scope = ExternalListingScope.open(compiled, "s3")) {
            ExternalListingScope.listRequest();
            ExternalListingScope.listed(7);
            ExternalListingScope.filtered(ListingFilterReason.INCLUDE_EXCLUDE);
        }
        StatementUsage cached = compiled.compiledCopy();
        Assert.assertTrue(cached.getListings().isEmpty());

        StatementUsage reused = new StatementUsage();
        reused.addCompiled(cached);
        reused.addCompiled(compiled);
        Assert.assertTrue(reused.getListings().isEmpty());
        Assert.assertEquals(0, reused.getListedFiles());
        Assert.assertEquals(0, reused.getFilteredFiles());
        Assert.assertEquals(0, reused.getListRequests());
    }

    @Test
    public void labelsAreLowerCase() {
        Assert.assertEquals("include_exclude", ListingFilterReason.INCLUDE_EXCLUDE.label());
        Assert.assertEquals("cluster_by", QueryFeature.CLUSTER_BY.label());
        Assert.assertEquals("cbo", QueryOptimizer.CBO.label());
        Assert.assertEquals("missing_samples", RboReason.MISSING_SAMPLES.label());
    }
}
