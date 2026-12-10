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
package org.apache.asterix.translator;

import org.apache.asterix.translator.IStatementExecutor.Stats;
import org.junit.Assert;
import org.junit.Test;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;

/** What a statement of a request that carries several is recorded as having produced. */
public class StatementStatsTest {

    private static final double HIT_RATIO = 0.5;

    /** Two statements whose jobs report the same figures each report them. */
    @Test
    public void figuresEqualToThePreviousStatementsAreReported() {
        Stats request = new Stats();
        request.beginStatement();
        reportJob(request, 10);
        assertJobFigures(10, request.endStatement());

        request.beginStatement();
        reportJob(request, 10);
        assertJobFigures(10, request.endStatement());
    }

    /** A statement that compiles and then fails reports its compile time, and nothing of the job before it. */
    @Test
    public void onlyTheFiguresAStatementRecordedAreReported() {
        Stats request = new Stats();
        request.beginStatement();
        reportJob(request, 10);
        request.endStatement();

        request.beginStatement();
        request.setCompileTimeNanos(10);
        Stats statement = request.endStatement();
        Assert.assertEquals(10, statement.getCompileTimeNanos());
        assertNoJobRan(statement);
    }

    /** A statement that runs no job reports none, and leaves the request reporting its last job. */
    @Test
    public void aStatementWithoutAJobReportsNoneAndKeepsTheRequests() {
        Stats request = new Stats();
        request.beginStatement();
        reportJob(request, 10);
        request.endStatement();

        request.beginStatement();
        Stats statement = request.endStatement();
        Assert.assertEquals(0, statement.getCompileTimeNanos());
        assertNoJobRan(statement);
        assertJobFigures(10, request);
    }

    /** Rows, their size and warnings add up over the request, and each statement reports its own share. */
    @Test
    public void whatAccumulatesIsSplitByStatement() {
        Stats request = new Stats();
        request.beginStatement();
        recordRows(request, 2, 5);
        request.updateTotalWarningsCount(1);
        Stats first = request.endStatement();

        request.beginStatement();
        recordRows(request, 3, 7);
        request.updateTotalWarningsCount(4);
        Stats second = request.endStatement();
        // recorded for the request alone, as the parser's warnings are once every statement has run
        request.updateTotalWarningsCount(1);

        assertAccumulated(2, 10, 1, first);
        assertAccumulated(3, 21, 4, second);
        assertAccumulated(5, 31, 6, request);
    }

    /** The files listed and filtered out add up over the request, and each statement reports its own. */
    @Test
    public void listingAddsUpAndIsSplitByStatement() {
        Stats request = new Stats();
        request.beginStatement();
        request.addListing(10, 4);
        Stats first = request.endStatement();

        request.beginStatement();
        Stats second = request.endStatement();

        request.beginStatement();
        request.addListing(5, 1);
        Stats third = request.endStatement();

        Assert.assertEquals(10, first.getListedFiles());
        Assert.assertEquals(4, first.getFilteredFiles());
        Assert.assertEquals(0, second.getListedFiles());
        Assert.assertEquals(0, second.getFilteredFiles());
        Assert.assertEquals(5, third.getListedFiles());
        Assert.assertEquals(1, third.getFilteredFiles());
        Assert.assertEquals(15, request.getListedFiles());
        Assert.assertEquals(5, request.getFilteredFiles());
    }

    /** The bytes spilled add up over the request's jobs, and each statement reports its own. */
    @Test
    public void spillAddsUpAndIsSplitByStatement() {
        Stats request = new Stats();
        request.beginStatement();
        request.addSpill(100, 300);
        request.addSpill(20, 40);
        Stats first = request.endStatement();

        request.beginStatement();
        Stats second = request.endStatement();

        request.beginStatement();
        request.addSpill(7, 0);
        Stats third = request.endStatement();

        Assert.assertEquals(120, first.getSpillBytesWritten());
        Assert.assertEquals(340, first.getSpillBytesRead());
        Assert.assertEquals(0, second.getSpillBytesWritten());
        Assert.assertEquals(0, second.getSpillBytesRead());
        Assert.assertEquals(7, third.getSpillBytesWritten());
        Assert.assertEquals(0, third.getSpillBytesRead());
        Assert.assertEquals(127, request.getSpillBytesWritten());
        Assert.assertEquals(340, request.getSpillBytesRead());
    }

    /** The way the result printer records a row: by setting the totals it has reached. */
    private static void recordRows(Stats stats, int rows, int rowSize) {
        for (int i = 0; i < rows; i++) {
            stats.setCount(stats.getCount() + 1);
            stats.setSize(stats.getSize() + rowSize);
        }
    }

    private static void assertAccumulated(long count, long size, long warnings, Stats stats) {
        Assert.assertEquals(count, stats.getCount());
        Assert.assertEquals(size, stats.getSize());
        Assert.assertEquals(warnings, stats.getTotalWarningsCount());
    }

    private static void reportJob(Stats stats, long figure) {
        stats.setCompileTimeNanos(figure);
        stats.setQueueWaitTimeNanos(figure);
        stats.setProcessedObjects(figure);
        stats.setBufferCacheHitRatio(HIT_RATIO);
        stats.setBufferCachePageReadCount(figure);
        stats.setCloudReadRequestsCount(figure);
        stats.setCloudPagesReadCount(figure);
        stats.setCloudPagesPersistedCount(figure);
        stats.setJobProfile(JsonNodeFactory.instance.objectNode());
        stats.setCachedPlan(true);
    }

    private static void assertJobFigures(long expected, Stats stats) {
        Assert.assertEquals(expected, stats.getCompileTimeNanos());
        Assert.assertEquals(expected, stats.getQueueWaitTimeNanos());
        Assert.assertEquals(expected, stats.getProcessedObjects());
        Assert.assertEquals(HIT_RATIO, stats.getBufferCacheHitRatio(), 0);
        Assert.assertEquals(expected, stats.getBufferCachePageReadCount());
        Assert.assertEquals(expected, stats.getCloudReadRequestsCount());
        Assert.assertEquals(expected, stats.getCloudPagesReadCount());
        Assert.assertEquals(expected, stats.getCloudPagesPersistedCount());
        Assert.assertNotNull(stats.getJobProfile());
        Assert.assertTrue(stats.isCachedPlan());
    }

    private static void assertNoJobRan(Stats stats) {
        Assert.assertEquals(0, stats.getQueueWaitTimeNanos());
        Assert.assertEquals(0, stats.getProcessedObjects());
        Assert.assertTrue(Double.isNaN(stats.getBufferCacheHitRatio()));
        Assert.assertEquals(0, stats.getBufferCachePageReadCount());
        Assert.assertEquals(0, stats.getCloudReadRequestsCount());
        Assert.assertEquals(0, stats.getCloudPagesReadCount());
        Assert.assertEquals(0, stats.getCloudPagesPersistedCount());
        Assert.assertNull(stats.getJobProfile());
        Assert.assertFalse(stats.isCachedPlan());
    }
}
