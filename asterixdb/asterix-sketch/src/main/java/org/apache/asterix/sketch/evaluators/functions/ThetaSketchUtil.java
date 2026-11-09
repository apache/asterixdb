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

import org.apache.datasketches.memory.Memory;
import org.apache.datasketches.theta.Sketches;
import org.apache.hyracks.api.exceptions.HyracksDataException;

/**
 * Reads serialized theta sketches: wraps them for merging, and reads their estimate.
 */
public final class ThetaSketchUtil {

    /** Wraps a serialized theta sketch, without copying it. */
    public static Memory wrap(byte[] bytes, int start, int length) {
        return Memory.wrap(bytes, start, length, ByteOrder.LITTLE_ENDIAN);
    }

    /**
     * Returns the distinct-count estimate of a serialized theta sketch, rounded to the nearest whole number. It is
     * read from the sketch's header, without creating a sketch object.
     */
    public static long estimate(byte[] bytes, int start, int length) throws HyracksDataException {
        try {
            return Math.round(Sketches.getEstimate(wrap(bytes, start, length)));
        } catch (RuntimeException e) {
            throw HyracksDataException.create(e);
        }
    }
}
