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
package org.apache.asterix.external.util.iceberg;

import java.io.Serializable;
import java.time.ZoneId;

/**
 * How a collection reads temporal values, as far as pruning on a variant sub-field's temporal bounds depends on it.
 * The engine compares what the parser produced, so a bound is only comparable with a temporal literal when the value
 * it bounds is read back as that same temporal type, in the same frame.
 *
 * @param enabled         {@code variantTemporalStatsPushdown}: when off, temporal literals are never typed, so a
 *                        temporal sub-field is pruned on no more than before this existed
 * @param timestampAsLong {@code timestamp-to-long}: timestamps are read as numbers, so a datetime literal never matches
 * @param dateAsInt       {@code date-to-int}: dates are read as numbers, so a date literal never matches
 * @param timeAsInt       {@code time-to-int}: times are read as numbers, so a time literal never matches
 * @param zone            the configured {@code timezone}, or {@code null}: the parser shifts every UTC-adjusted
 *                        timestamp into it on read, so a {@code TIMESTAMPTZ} bound is compared with the literal only
 *                        after the literal is converted back to UTC
 */
public record TemporalReadOptions(boolean enabled, boolean timestampAsLong, boolean dateAsInt, boolean timeAsInt,
        ZoneId zone) implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Temporal pruning on, temporal values read as their own types, no timezone configured. */
    public static final TemporalReadOptions DEFAULT = new TemporalReadOptions(true, false, false, false, null);
}
