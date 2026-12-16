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
package org.apache.asterix.external.util;

import java.util.HashMap;
import java.util.Map;

import org.apache.asterix.common.external.IExternalFilterEvaluator;
import org.apache.asterix.common.usage.ExternalListingScope;
import org.apache.asterix.common.usage.ListingFilterReason;
import org.apache.asterix.common.usage.StatementUsage;
import org.apache.asterix.external.input.filter.NoOpExternalFilterEvaluatorFactory;
import org.apache.asterix.external.input.record.reader.abstracts.AbstractExternalInputStreamFactory.IncludeExcludeMatcher;
import org.apache.hyracks.api.exceptions.IWarningCollector;
import org.apache.hyracks.api.exceptions.NoOpWarningCollector;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/** Which test a listed key fails, and that the failure is recorded against the statement listing it. */
public class ListingFilterReasonTest {

    private static final IWarningCollector WARNINGS = NoOpWarningCollector.INSTANCE;
    private IExternalFilterEvaluator evaluator;
    private IncludeExcludeMatcher matcher;
    private ExternalDataPrefix prefix;

    @Before
    public void setUp() throws Exception {
        evaluator = NoOpExternalFilterEvaluatorFactory.INSTANCE.create(null, WARNINGS);
        Map<String, String> configuration = new HashMap<>();
        configuration.put(ExternalDataConstants.KEY_EXTERNAL_SOURCE_TYPE,
                ExternalDataConstants.KEY_ADAPTER_NAME_AWS_S3);
        configuration.put(ExternalDataConstants.CONTAINER_NAME_FIELD_NAME, "bucket");
        configuration.put(ExternalDataConstants.DEFINITION_FIELD_NAME, "data/");
        configuration.put(ExternalDataConstants.KEY_EXCLUDE, "*.csv");
        matcher = ExternalDataUtils.getIncludeExcludeMatchers(configuration);
        prefix = new ExternalDataPrefix(configuration);
    }

    @Test
    public void eachKeyIsClassifiedByTheFirstTestItFails() throws Exception {
        Assert.assertNull(reason("data/a.json"));
        Assert.assertEquals(ListingFilterReason.NOT_A_FILE, reason(""));
        Assert.assertEquals(ListingFilterReason.NOT_A_FILE, reason("data/sub/"));
        // a directory marker that the patterns would also exclude is still not a file
        Assert.assertEquals(ListingFilterReason.NOT_A_FILE, reason("data/a.csv/"));
        Assert.assertEquals(ListingFilterReason.INCLUDE_EXCLUDE, reason("data/a.csv"));
        // the key is no deeper than the path, so it cannot be a file under it
        Assert.assertEquals(ListingFilterReason.PATH_FILTER, reason("data"));
    }

    @Test
    public void aStoreThatReportsDirectoriesItselfIsTrusted() throws Exception {
        Assert.assertEquals(ListingFilterReason.NOT_A_FILE, ExternalDataUtils.filterReason(false, "data/a.json",
                matcher.getPredicate(), matcher.getMatchersList(), prefix, evaluator, WARNINGS));
        Assert.assertNull(ExternalDataUtils.filterReason(true, "data/a.json", matcher.getPredicate(),
                matcher.getMatchersList(), prefix, evaluator, WARNINGS));
    }

    @Test
    public void evaluateRecordsWhatItRejects() throws Exception {
        StatementUsage usage = new StatementUsage();
        try (ExternalListingScope scope = ExternalListingScope.open(usage, "s3")) {
            Assert.assertTrue(evaluate("data/a.json"));
            Assert.assertFalse(evaluate("data/sub/"));
            Assert.assertFalse(evaluate("data/a.csv"));
            Assert.assertFalse(evaluate("data/b.csv"));
            Assert.assertFalse(evaluate("data"));
            Assert.assertFalse(ExternalDataUtils.evaluate(false, "data/c.json", matcher.getPredicate(),
                    matcher.getMatchersList(), prefix, evaluator, WARNINGS));
        }
        Assert.assertEquals(5, usage.getFilteredFiles());
        Assert.assertEquals(2, usage.getFilteredFiles(ListingFilterReason.NOT_A_FILE));
        Assert.assertEquals(2, usage.getFilteredFiles(ListingFilterReason.INCLUDE_EXCLUDE));
        Assert.assertEquals(1, usage.getFilteredFiles(ListingFilterReason.PATH_FILTER));
    }

    private ListingFilterReason reason(String key) throws Exception {
        return ExternalDataUtils.filterReason(key, matcher.getPredicate(), matcher.getMatchersList(), prefix, evaluator,
                WARNINGS);
    }

    private boolean evaluate(String key) throws Exception {
        return ExternalDataUtils.evaluate(key, matcher.getPredicate(), matcher.getMatchersList(), prefix, evaluator,
                WARNINGS);
    }
}
