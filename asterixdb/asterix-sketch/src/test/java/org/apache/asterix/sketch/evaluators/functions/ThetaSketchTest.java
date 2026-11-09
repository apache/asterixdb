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

import org.apache.datasketches.theta.SetOperation;
import org.apache.datasketches.theta.Union;
import org.apache.datasketches.theta.UpdateSketch;
import org.apache.hyracks.algebricks.core.config.AlgebricksConfig;
import org.junit.Assert;
import org.junit.Test;

/**
 * Checks that sketches built and merged the way the theta sketch aggregate does it are read back correctly by
 * {@link ThetaSketchUtil}.
 */
public class ThetaSketchTest {

    private static final int K = AlgebricksConfig.SKETCH_THETA_K_DEFAULT;

    private static UpdateSketch newSketch() {
        return UpdateSketch.builder().setNominalEntries(K).build();
    }

    /** Serializes a sketch the way SqlThetaSketchAggregateFunction does. */
    private static byte[] toBytes(UpdateSketch sketch) {
        sketch.rebuild();
        return sketch.compact().toByteArray();
    }

    private static long estimate(byte[] sketch) throws Exception {
        return ThetaSketchUtil.estimate(sketch, 0, sketch.length);
    }

    private static Union merge(byte[]... sketches) {
        Union union = SetOperation.builder().setNominalEntries(K).buildUnion();
        for (byte[] sketch : sketches) {
            union.union(ThetaSketchUtil.wrap(sketch, 0, sketch.length));
        }
        return union;
    }

    @Test
    public void emptySketchEstimatesZero() throws Exception {
        Assert.assertEquals(0, estimate(toBytes(newSketch())));
    }

    @Test
    public void smallInputIsExactAndDeduplicated() throws Exception {
        UpdateSketch sketch = newSketch();
        for (int i = 0; i < 3; i++) {
            sketch.update(new byte[] { 1, 1 });
            sketch.update(new byte[] { 1, 2 });
            sketch.update(new byte[] { 3, 'u', '1' });
        }
        Assert.assertEquals(3, estimate(toBytes(sketch)));
    }

    @Test
    public void reusedKeyArrayIsSafe() throws Exception {
        // the aggregate reuses one array for every value; each value must still be counted
        UpdateSketch sketch = newSketch();
        byte[] key = new byte[1];
        for (int v = 0; v < 100; v++) {
            key[0] = (byte) v;
            sketch.update(key);
        }
        Assert.assertEquals(100, estimate(toBytes(sketch)));
    }

    @Test
    public void mergedAndSingleSketchesStayWithinError() throws Exception {
        int distinct = 100_000;
        UpdateSketch whole = newSketch();
        UpdateSketch part1 = newSketch();
        UpdateSketch part2 = newSketch();
        for (long i = 0; i < distinct; i++) {
            whole.update(i);
            // the two partitions overlap: duplicates across partitions must be counted once
            (i % 3 == 0 ? part1 : part2).update(i);
            if (i % 10 == 0) {
                part1.update(i);
            }
        }
        long merged = estimate(merge(toBytes(part1), toBytes(part2)).getResult().toByteArray());
        long single = estimate(toBytes(whole));
        // about 4 standard errors at the default K (1/sqrt(K) is 2.2%), so a correct sketch does not fail by chance
        Assert.assertTrue("merged estimate " + merged, Math.abs(merged - distinct) <= distinct * 0.09);
        Assert.assertTrue("single estimate " + single, Math.abs(single - distinct) <= distinct * 0.09);
    }

    @Test
    public void serializedSketchIsAtMostAboutEightBytesPerEntry() {
        UpdateSketch sketch = newSketch();
        for (long i = 0; i < 1_000_000; i++) {
            sketch.update(i);
        }
        Assert.assertTrue(toBytes(sketch).length <= 8 * K + 32);
    }

    @Test
    public void mergeAcceptsAnEmptySketch() throws Exception {
        UpdateSketch one = newSketch();
        one.update(42L);
        Assert.assertEquals(1, estimate(merge(toBytes(newSketch()), toBytes(one)).getResult().toByteArray()));
    }
}
