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

package org.apache.asterix.runtime.aggregates.std;

import java.math.BigDecimal;

import org.apache.asterix.om.base.ADouble;
import org.apache.asterix.om.base.AFloat;
import org.apache.asterix.om.base.AInt16;
import org.apache.asterix.om.base.AInt32;
import org.apache.asterix.om.base.AInt64;
import org.apache.asterix.om.base.AInt8;
import org.apache.asterix.om.base.IAObject;

/**
 * The level of an exact quantile: how the compiler reads and checks it, and which position of the sorted values it
 * selects at runtime.
 */
public final class QuantileExactHelper {

    public static final String QUANTILE_EXACT = "quantile_exact";
    public static final String ARRAY_QUANTILE_EXACT = "array_quantile_exact";

    private QuantileExactHelper() {
    }

    /**
     * @param levelObject a constant given as a level
     * @return the level the constant stands for, or NaN when it is not numeric
     */
    public static double getLevel(IAObject levelObject) {
        switch (levelObject.getType().getTypeTag()) {
            case TINYINT:
                return ((AInt8) levelObject).getByteValue();
            case SMALLINT:
                return ((AInt16) levelObject).getShortValue();
            case INTEGER:
                return ((AInt32) levelObject).getIntegerValue();
            case BIGINT:
                return ((AInt64) levelObject).getLongValue();
            case FLOAT:
                // widening 0.29f gives 0.28999999165534973, which position() would floor one value too low
                return Double.parseDouble(Float.toString(((AFloat) levelObject).getFloatValue()));
            case DOUBLE:
                return ((ADouble) levelObject).getDoubleValue();
            default:
                return Double.NaN;
        }
    }

    /**
     * @return whether {@code level} is from 0 to 1; NaN is not
     */
    public static boolean isValidLevel(double level) {
        return level >= 0 && level <= 1;
    }

    /**
     * @param level the level a runtime step was given
     * @return {@code level}
     * @throws IllegalStateException if the level is not from 0 to 1
     */
    static double checkLevel(double level) {
        // the compiler rejects a call without a valid level, and the descriptors start with a NaN level rather than 0,
        // so this only fails if a level is ever lost on the way; it must not be read as 0, which is a valid level
        if (!isValidLevel(level)) {
            throw new IllegalStateException("invalid quantile level: " + level);
        }
        return level;
    }

    /**
     * @param count the number of sorted values, at least 1
     * @return the 0-based position of the value to read: {@code floor(level * count)}, or the last value when that is
     *         past the end
     */
    static long position(double level, long count) {
        // in double arithmetic 0.29 * 100 is 28.999999999999996, so the product is taken on the level as written
        long position = new BigDecimal(Double.toString(level)).multiply(BigDecimal.valueOf(count)).longValue();
        return Math.min(position, count - 1);
    }
}
