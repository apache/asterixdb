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
package org.apache.asterix.common.context;

import java.util.concurrent.TimeUnit;

import org.apache.asterix.common.api.INcApplicationContext;
import org.apache.asterix.common.config.StorageProperties;
import org.apache.hyracks.api.application.INCServiceContext;
import org.apache.hyracks.storage.common.IResource;
import org.apache.hyracks.storage.common.buffercache.IRateLimiter;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

public class DiskWriteRateLimiterProviderTest {

    @Test
    public void aRateChangeReachesLimitersAlreadyInUse() throws Exception {
        StorageProperties storageProperties = Mockito.mock(StorageProperties.class);
        Mockito.when(storageProperties.getWriteRateLimit()).thenReturn(0L);
        INcApplicationContext appCtx = Mockito.mock(INcApplicationContext.class);
        Mockito.when(appCtx.getStorageProperties()).thenReturn(storageProperties);
        INCServiceContext serviceCtx = Mockito.mock(INCServiceContext.class);
        Mockito.when(serviceCtx.getApplicationContext()).thenReturn(appCtx);
        IResource resource = Mockito.mock(IResource.class);
        Mockito.when(resource.getPath()).thenReturn("storage/partition_3/Default/ds/0/idx");

        DiskWriteRateLimiterProvider provider = new DiskWriteRateLimiterProvider();
        IRateLimiter limiter = provider.getRateLimiter(serviceCtx, resource);
        Assert.assertTrue(elapsedMillis(limiter, 1000) < 500);

        // one permit a second: the first is granted at once, the next must wait for it
        provider.setWriteRateLimit(1);
        Assert.assertSame(limiter, provider.getRateLimiter(serviceCtx, resource));
        limiter.request(1);
        Assert.assertTrue(elapsedMillis(limiter, 1) >= 500);

        provider.setWriteRateLimit(0);
        Assert.assertTrue(elapsedMillis(limiter, 1000) < 500);
    }

    private static long elapsedMillis(IRateLimiter limiter, int permits) throws Exception {
        long start = System.nanoTime();
        limiter.request(permits);
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }
}
