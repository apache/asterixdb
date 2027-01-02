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

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;

import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;

/**
 * Counts the calls of the external HTTP functions of a node, in all and per function, for a product layer to report.
 * A call is one evaluation that tries to send its request, with its retries and its re-send on a 401. The counts only
 * grow. The node's counts also keep how long its calls took as a distribution, which a function's do not, so that
 * reporting it per function does not multiply the function's counts by the number of buckets.
 */
public final class HttpFunctionStats {

    // the upper bounds, inclusive, of the buckets of call durations: they include the default call timeout and the
    // maximum one, so that the calls that come close to a timeout can be told apart
    private static final double[] CALL_SECONDS_BOUNDS = { 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120 };
    private static final long[] CALL_NANOS_BOUNDS =
            Arrays.stream(CALL_SECONDS_BOUNDS).mapToLong(s -> (long) (s * TimeUnit.SECONDS.toNanos(1))).toArray();

    public enum Counter {
        /** calls, cancelled ones included, which no {@code FAILED_} counter counts */
        CALLS,
        /** the time the calls took, in nanoseconds, which {@link Counters#addCallNanos(long)} adds */
        CALL_NANOS,
        /** calls that failed because the endpoint answered an error status */
        FAILED_STATUS,
        /** calls that failed because they timed out */
        FAILED_TIMEOUT,
        /**
         * calls that failed because the endpoint throttled them and waiting to retry would pass their timeout. An
         * endpoint that still throttles after the last retry counts as {@link #FAILED_STATUS}.
         */
        FAILED_RATE_LIMITED,
        /** calls that failed because the egress policy refused their request, whatever the refusal's error code */
        FAILED_BLOCKED,
        /** calls that failed for any other reason */
        FAILED_OTHER,
        /** requests sent again because the endpoint throttled them */
        RETRIES,
        /** requests the node's rate limit delayed */
        RATE_LIMITED,
        /** the size of the requests the calls tried to send, URL, headers and body, as their size limit counts it */
        BYTES_SENT,
        /** the size of the response bodies read as results, in bytes */
        BYTES_RECEIVED,
        /** calls that send credentials or headers, the endpoint's or the function's, over http */
        UNENCRYPTED_CALLS
    }

    /** The counts of one function, or of the node. A function's counts add to the node's. */
    public static final class Counters {
        private final LongAdder[] values = new LongAdder[Counter.values().length];
        private final Counters node;
        // the calls whose duration is in each bucket, and above the last bound in the last one; only the node's
        private final LongAdder[] callBuckets;
        // when a call last asked for a function's counts; written and read only inside the map's atomic operations
        private long lastUsedNanos;

        private Counters(Counters node) {
            this.node = node;
            for (int i = 0; i < values.length; i++) {
                values[i] = new LongAdder();
            }
            if (node == null) {
                callBuckets = new LongAdder[CALL_NANOS_BOUNDS.length + 1];
                for (int i = 0; i < callBuckets.length; i++) {
                    callBuckets[i] = new LongAdder();
                }
            } else {
                callBuckets = null;
            }
        }

        /** Adds a call that took {@code nanos} to {@link Counter#CALL_NANOS}, and to the node's distribution. */
        public void addCallNanos(long nanos) {
            values[Counter.CALL_NANOS.ordinal()].add(nanos);
            if (node != null) {
                node.addCallNanos(nanos);
            } else {
                callBuckets[bucketOf(nanos)].increment();
            }
        }

        public void add(Counter counter, long amount) {
            values[counter.ordinal()].add(amount);
            if (node != null) {
                node.add(counter, amount);
            }
        }

        public void increment(Counter counter) {
            add(counter, 1);
        }

        public long get(Counter counter) {
            return values[counter.ordinal()].sum();
        }

        /**
         * @return the number of calls in each bucket of {@link #getCallSecondsBounds()}, not cumulative, with one more
         *         element at the end for the calls above the last bound; empty for a function's counts
         */
        public long[] getCallBucketCounts() {
            return callBuckets == null ? new long[0] : Arrays.stream(callBuckets).mapToLong(LongAdder::sum).toArray();
        }
    }

    /** @return the upper bounds, in seconds and inclusive, of the buckets of call durations, in increasing order */
    public static double[] getCallSecondsBounds() {
        return CALL_SECONDS_BOUNDS.clone();
    }

    private static int bucketOf(long nanos) {
        int i = 0;
        while (i < CALL_NANOS_BOUNDS.length && nanos > CALL_NANOS_BOUNDS[i]) {
            i++;
        }
        return i;
    }

    // much longer than a call can take, so that the counts of a call in progress are never forgotten
    private static final long FUNCTION_IDLE_NANOS = TimeUnit.HOURS.toNanos(1);

    private final Counters node = new Counters(null);
    private final Map<FunctionIdentifier, Counters> functions = new ConcurrentHashMap<>();
    private final long idleNanos;
    private final LongSupplier clock;

    public HttpFunctionStats() {
        this(FUNCTION_IDLE_NANOS, System::nanoTime);
    }

    HttpFunctionStats(long idleNanos, LongSupplier clock) {
        this.idleNanos = idleNanos;
        this.clock = clock;
    }

    /** @return the counts of all the functions of the node */
    public Counters getNodeCounters() {
        return node;
    }

    /**
     * @return the counts of {@code function}, which start at 0 the first time they are asked for, or the first time
     *         after {@link #getAllFunctionCounters()} forgot them. A caller asks for them at each call rather than
     *         keeping them, so that the call counts in the function's current counts.
     */
    public Counters getFunctionCounters(FunctionIdentifier function) {
        long now = clock.getAsLong();
        return functions.compute(function, (f, counters) -> {
            Counters used = counters == null ? new Counters(node) : counters;
            used.lastUsedNanos = now;
            return used;
        });
    }

    /**
     * Forgets the counts of the functions that no call has asked for in an hour, so that a function that was dropped,
     * or is no longer called, stops being reported; its calls stay in the node's counts. A function called again
     * starts again at 0, as a counter does when its node restarts.
     *
     * @return the counts of each function called on the node within the last hour
     */
    public Map<FunctionIdentifier, Counters> getAllFunctionCounters() {
        long now = clock.getAsLong();
        for (FunctionIdentifier function : functions.keySet()) {
            functions.computeIfPresent(function,
                    (f, counters) -> now - counters.lastUsedNanos > idleNanos ? null : counters);
        }
        return Collections.unmodifiableMap(functions);
    }
}
