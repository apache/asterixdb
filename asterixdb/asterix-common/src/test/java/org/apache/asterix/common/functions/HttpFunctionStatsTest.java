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
package org.apache.asterix.common.functions;

import static org.apache.asterix.common.functions.HttpFunctionStats.Counter.BYTES_SENT;
import static org.apache.asterix.common.functions.HttpFunctionStats.Counter.CALLS;
import static org.apache.asterix.common.functions.HttpFunctionStats.Counter.CALL_NANOS;

import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.asterix.common.functions.HttpFunctionStats.Counters;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.junit.Assert;
import org.junit.Test;

public class HttpFunctionStatsTest {

    private static final FunctionIdentifier F = new FunctionIdentifier("Default", "Default", "f", 1);
    private static final FunctionIdentifier G = new FunctionIdentifier("Default", "Default", "g", 1);

    @Test
    public void functionCountsAddToNodeCounts() {
        HttpFunctionStats stats = new HttpFunctionStats();
        stats.getFunctionCounters(F).increment(CALLS);
        stats.getFunctionCounters(F).add(BYTES_SENT, 10);
        stats.getFunctionCounters(G).increment(CALLS);

        Assert.assertEquals(1, stats.getFunctionCounters(F).get(CALLS));
        Assert.assertEquals(10, stats.getFunctionCounters(F).get(BYTES_SENT));
        Assert.assertEquals(1, stats.getFunctionCounters(G).get(CALLS));
        Assert.assertEquals(0, stats.getFunctionCounters(G).get(BYTES_SENT));
        Assert.assertEquals(2, stats.getNodeCounters().get(CALLS));
        Assert.assertEquals(10, stats.getNodeCounters().get(BYTES_SENT));
    }

    @Test
    public void eachFunctionHasOneSetOfCounts() {
        HttpFunctionStats stats = new HttpFunctionStats();
        Counters f = stats.getFunctionCounters(F);
        Assert.assertSame(f, stats.getFunctionCounters(new FunctionIdentifier("Default", "Default", "f", 1)));
        Assert.assertEquals(Map.of(F, f), stats.getAllFunctionCounters());
    }

    @Test
    public void idleFunctionsAreForgottenButStayInTheNodeCounts() {
        AtomicLong now = new AtomicLong();
        HttpFunctionStats stats = new HttpFunctionStats(10, now::get);
        Counters f = stats.getFunctionCounters(F);
        f.increment(CALLS);
        stats.getFunctionCounters(G).increment(CALLS);

        now.set(10);
        stats.getFunctionCounters(G).increment(CALLS);
        Assert.assertEquals(Map.of(F, f, G, stats.getFunctionCounters(G)), stats.getAllFunctionCounters());

        now.set(11);
        Assert.assertEquals(Map.of(G, stats.getFunctionCounters(G)), stats.getAllFunctionCounters());
        Assert.assertEquals(3, stats.getNodeCounters().get(CALLS));

        Counters again = stats.getFunctionCounters(F);
        Assert.assertNotSame(f, again);
        Assert.assertEquals(0, again.get(CALLS));
    }

    @Test
    public void onlyTheNodeKeepsTheDistributionOfCallDurations() {
        HttpFunctionStats stats = new HttpFunctionStats();
        double[] bounds = HttpFunctionStats.getCallSecondsBounds();
        Assert.assertEquals(0.05, bounds[0], 0);
        Assert.assertEquals(120, bounds[bounds.length - 1], 0);

        Counters f = stats.getFunctionCounters(F);
        f.addCallNanos(TimeUnit.MILLISECONDS.toNanos(50)); // on the first bound, which is inclusive
        f.addCallNanos(TimeUnit.MILLISECONDS.toNanos(51));
        stats.getFunctionCounters(G).addCallNanos(TimeUnit.SECONDS.toNanos(30));
        f.addCallNanos(TimeUnit.SECONDS.toNanos(121));

        long[] expected = new long[bounds.length + 1];
        expected[0] = 1;
        expected[1] = 1;
        expected[Arrays.binarySearch(bounds, 30)] = 1;
        expected[bounds.length] = 1;
        Assert.assertArrayEquals(expected, stats.getNodeCounters().getCallBucketCounts());
        Assert.assertEquals(0, f.getCallBucketCounts().length);
        Assert.assertEquals(TimeUnit.MILLISECONDS.toNanos(101) + TimeUnit.SECONDS.toNanos(121), f.get(CALL_NANOS));
        Assert.assertEquals(TimeUnit.MILLISECONDS.toNanos(101) + TimeUnit.SECONDS.toNanos(151),
                stats.getNodeCounters().get(CALL_NANOS));
    }
}
