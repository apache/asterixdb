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

import java.nio.ByteOrder;

import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.datasketches.memory.Memory;
import org.apache.hyracks.api.exceptions.HyracksDataException;

/**
 * Reads serialized KLL sketches: wraps them for merging and reading, and checks percentiles.
 */
public final class KllSketchUtil {

    private KllSketchUtil() {
    }

    /** Wraps a serialized KLL sketch, read-only and without copying it. */
    public static KllDoublesSketch wrap(byte[] bytes, int start, int length) throws HyracksDataException {
        try {
            return KllDoublesSketch.wrap(Memory.wrap(bytes, start, length, ByteOrder.LITTLE_ENDIAN));
        } catch (RuntimeException e) {
            throw HyracksDataException.create(e);
        }
    }

    /** Returns whether {@code q} is a percentile the sketch accepts: between 0 and 1, inclusive (NaN is not). */
    public static boolean isValidPercentile(double q) {
        return q >= 0 && q <= 1;
    }
}
