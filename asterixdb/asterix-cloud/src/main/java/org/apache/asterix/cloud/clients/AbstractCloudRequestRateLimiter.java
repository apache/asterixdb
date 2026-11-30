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
package org.apache.asterix.cloud.clients;

import org.apache.asterix.cloud.clients.profiler.limiter.IRateLimiter;
import org.apache.asterix.cloud.clients.profiler.limiter.IRequestRateLimiter;
import org.apache.asterix.cloud.clients.profiler.limiter.NoOpRateLimiter;
import org.apache.asterix.cloud.clients.profiler.limiter.TokenBasedRateLimiter;

/**
 * Limits read and write requests to a cloud store. The limits can be changed while requests are being made: requests
 * already waiting for a token keep waiting on the limiter they started with, and later requests use the new one.
 */
public abstract class AbstractCloudRequestRateLimiter implements IRequestRateLimiter {

    protected volatile IRateLimiter writeLimiter;
    protected volatile IRateLimiter readLimiter;
    // throttles counted by limiters since replaced, so that the reported totals never go backwards
    private long retiredWriteThrottles;
    private long retiredReadThrottles;

    public AbstractCloudRequestRateLimiter(int writeMaxRequestsPerSeconds, int readMaxRequestsPerSeconds,
            long tokenAcquireTimeout) {
        this.writeLimiter = createLimiter(writeMaxRequestsPerSeconds, tokenAcquireTimeout);
        this.readLimiter = createLimiter(readMaxRequestsPerSeconds, tokenAcquireTimeout);
    }

    /**
     * Replaces the limits applied to requests made from now on.
     *
     * @param writeMaxRequestsPerSeconds the new write limit, or 0 or less for none
     * @param readMaxRequestsPerSeconds  the new read (and list) limit, or 0 or less for none
     * @param tokenAcquireTimeout        how long, in milliseconds, a request waits before refilling and retrying
     */
    public synchronized void setLimits(int writeMaxRequestsPerSeconds, int readMaxRequestsPerSeconds,
            long tokenAcquireTimeout) {
        IRateLimiter oldWrite = writeLimiter;
        IRateLimiter oldRead = readLimiter;
        writeLimiter = createLimiter(writeMaxRequestsPerSeconds, tokenAcquireTimeout);
        readLimiter = createLimiter(readMaxRequestsPerSeconds, tokenAcquireTimeout);
        retiredWriteThrottles += oldWrite.getThrottleCount();
        retiredReadThrottles += oldRead.getThrottleCount();
    }

    @Override
    public void writeRequest() {
        writeLimiter.acquire();
    }

    @Override
    public void readRequest() {
        readLimiter.acquire();
    }

    @Override
    public void listRequest() {
        readLimiter.acquire();
    }

    @Override
    public synchronized long getReadThrottleCount() {
        return retiredReadThrottles + readLimiter.getThrottleCount();
    }

    @Override
    public synchronized long getWriteThrottleCount() {
        return retiredWriteThrottles + writeLimiter.getThrottleCount();
    }

    private static IRateLimiter createLimiter(int maxRequestsPerSecond, long tokeAcquireTimeout) {
        if (maxRequestsPerSecond > 0) {
            return new TokenBasedRateLimiter(maxRequestsPerSecond, tokeAcquireTimeout);
        }
        return NoOpRateLimiter.INSTANCE;
    }
}
