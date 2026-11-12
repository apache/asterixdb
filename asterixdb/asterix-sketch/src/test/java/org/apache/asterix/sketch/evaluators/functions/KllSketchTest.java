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
package org.apache.asterix.sketch.evaluators.functions;

import org.apache.asterix.common.config.OptimizationConfUtil;
import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.datasketches.kll.KllSketch;
import org.apache.datasketches.quantilescommon.QuantileSearchCriteria;
import org.apache.hyracks.algebricks.core.config.AlgebricksConfig;
import org.junit.Assert;
import org.junit.Test;

/**
 * Checks that KLL sketches built, serialized and merged the way the KLL sketch aggregate does it give percentiles
 * within the sketch's rank error, also on large and skewed inputs, and that the memory budget covers any sketch.
 */
public class KllSketchTest {

    private static final int K = AlgebricksConfig.SKETCH_KLL_K_DEFAULT;
    // the library's bound holds with 99% confidence; allowing twice the bound makes a failure very unlikely
    private static final double TOLERANCE = 2 * KllSketch.getNormalizedRankError(K, false);

    /** Merges serialized sketches the way GlobalSqlKllSketchAggregateFunction does, and serializes the result. */
    private static byte[] merge(byte[]... sketches) throws Exception {
        KllDoublesSketch merged = KllDoublesSketch.newHeapInstance(K);
        for (byte[] sketch : sketches) {
            merged.merge(KllSketchUtil.wrap(sketch, 0, sketch.length));
        }
        return merged.toByteArray();
    }

    /** Reads a percentile the way KllPercentileDescriptor does. */
    private static double percentile(byte[] sketch, double q) throws Exception {
        return KllSketchUtil.wrap(sketch, 0, sketch.length).getQuantile(q, QuantileSearchCriteria.INCLUSIVE);
    }

    /** Builds one sketch per partition, the way SqlKllSketchAggregateFunction does, from values[i] on i % parts. */
    private static byte[][] buildPartitions(double[] values, int parts) {
        KllDoublesSketch[] sketches = new KllDoublesSketch[parts];
        for (int p = 0; p < parts; p++) {
            sketches[p] = KllDoublesSketch.newHeapInstance(K);
        }
        for (int i = 0; i < values.length; i++) {
            sketches[i % parts].update(values[i]);
        }
        byte[][] bytes = new byte[parts][];
        for (int p = 0; p < parts; p++) {
            bytes[p] = sketches[p].toByteArray();
        }
        return bytes;
    }

    @Test
    public void fewerValuesThanKAreExact() throws Exception {
        // the design doc's latencies, spread over three partitions
        double[] values = { 120, 95, 140, 2100, 110, 300, 280, 950, 310 };
        byte[] sketch = merge(buildPartitions(values, 3));
        Assert.assertEquals(95, percentile(sketch, 0), 0);
        Assert.assertEquals(120, percentile(sketch, 0.25), 0);
        Assert.assertEquals(280, percentile(sketch, 0.5), 0);
        Assert.assertEquals(2100, percentile(sketch, 0.99), 0);
        Assert.assertEquals(2100, percentile(sketch, 1), 0);
    }

    @Test
    public void emptySketchesStayEmptyThroughSerializationAndMerge() throws Exception {
        byte[] empty = KllDoublesSketch.newHeapInstance(K).toByteArray();
        Assert.assertTrue(KllSketchUtil.wrap(empty, 0, empty.length).isEmpty());
        byte[] merged = merge(empty, empty);
        Assert.assertTrue(KllSketchUtil.wrap(merged, 0, merged.length).isEmpty());
    }

    @Test
    public void mergeAcceptsAnEmptySketch() throws Exception {
        KllDoublesSketch one = KllDoublesSketch.newHeapInstance(K);
        one.update(42);
        Assert.assertEquals(42,
                percentile(merge(KllDoublesSketch.newHeapInstance(K).toByteArray(), one.toByteArray()), 0.5), 0);
    }

    @Test
    public void tenMillionValuesOnEightPartitionsStayWithinRankError() throws Exception {
        int n = 10_000_000;
        double[] values = new double[n];
        for (int i = 0; i < n; i++) {
            // 1 to n in a scrambled order: 7919 shares no factor with 10^7, so every value appears once
            values[i] = (i * 7919L) % n + 1;
        }
        byte[] sketch = merge(buildPartitions(values, 8));
        for (double q : new double[] { 0.01, 0.1, 0.5, 0.9, 0.99 }) {
            double answer = percentile(sketch, q);
            Assert.assertEquals("q = " + q + ", answer " + answer, q, answer / n, TOLERANCE);
        }
        // the merged sketch stays within the memory the compiler budgets for it
        Assert.assertTrue(sketch.length <= OptimizationConfUtil.getKllSketchMemorySize(K));
    }

    @Test
    public void skewedValuesStayWithinRankError() throws Exception {
        int n = 1_000_000;
        double[] values = new double[n];
        for (int i = 0; i < n; i++) {
            long v = (i * 7919L) % n + 1;
            values[i] = (double) v * v;
        }
        byte[] sketch = merge(buildPartitions(values, 8));
        for (double q : new double[] { 0.5, 0.9, 0.99 }) {
            double answer = percentile(sketch, q);
            Assert.assertEquals("q = " + q + ", answer " + answer, q, Math.floor(Math.sqrt(answer)) / n, TOLERANCE);
        }
    }

    @Test
    public void duplicateNegativeAndFractionalValues() throws Exception {
        int n = 1_000_000;
        double[] values = new double[n];
        for (int i = 0; i < n; i++) {
            // 100 values from -49.5 to 49.5, each n / 100 times
            values[i] = (i % 100) - 49.5;
        }
        double answer = percentile(merge(buildPartitions(values, 8)), 0.5);
        double rank = (answer + 50.5) / 100;
        Assert.assertEquals("answer " + answer, 0.5, rank, TOLERANCE + 0.01);
        Assert.assertEquals("the answer is one of the inputs", 0.5, answer - Math.floor(answer), 0);
    }

    @Test
    public void memoryBudgetCoversTheLargestSketch() {
        for (int k : new int[] { 8, K, 1000, 65535 }) {
            long bound = KllSketch.getMaxSerializedSizeBytes(k, 1L << 50, KllSketch.SketchType.DOUBLES_SKETCH, true);
            Assert.assertTrue("k = " + k, OptimizationConfUtil.getKllSketchMemorySize(k) >= bound);
        }
    }
}
