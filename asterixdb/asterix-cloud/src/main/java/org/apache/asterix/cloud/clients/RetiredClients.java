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

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Closes the clients a configuration reload has replaced, once the requests already made through them have had time
 * to finish. Closing them straight away would fail those requests, and a stream returned by one of them would stop
 * mid-read.
 */
public final class RetiredClients {

    /**
     * How long a replaced client stays open. Most requests take well under a second; this covers a large object
     * streamed to the local cache, while bounding how long an unused connection pool is kept.
     */
    public static final long DEFAULT_RETIRE_DELAY_SECONDS = 600;

    private static final Logger LOGGER = LogManager.getLogger();
    private static final ScheduledExecutorService CLOSER = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "cloud-client-retirer");
        thread.setDaemon(true);
        return thread;
    });

    private final long delayNanos;
    private final ScheduledExecutorService executor;
    private final Set<Retired> pending = ConcurrentHashMap.newKeySet();

    public RetiredClients() {
        this(DEFAULT_RETIRE_DELAY_SECONDS, TimeUnit.SECONDS, CLOSER);
    }

    RetiredClients(long delay, TimeUnit unit, ScheduledExecutorService executor) {
        this.delayNanos = unit.toNanos(delay);
        this.executor = executor;
    }

    /**
     * Schedules a replaced client to be closed once the retire delay has passed.
     *
     * @param description what is being closed, for the log
     * @param closer      closes it; called at most once
     */
    public void retire(String description, Runnable closer) {
        Retired retired = new Retired(description, closer);
        pending.add(retired);
        retired.future = executor.schedule(retired::close, delayNanos, TimeUnit.NANOSECONDS);
        LOGGER.debug("closing replaced {} in {}s", description, TimeUnit.NANOSECONDS.toSeconds(delayNanos));
    }

    /**
     * Closes every client still waiting to be closed, for use when the owner itself is closed.
     */
    public void closeAll() {
        for (Retired retired : pending) {
            if (retired.future != null) {
                retired.future.cancel(false);
            }
            retired.close();
        }
    }

    /**
     * @return how many replaced clients are still open
     */
    public int pendingCount() {
        return pending.size();
    }

    private final class Retired {
        private final String description;
        private final Runnable closer;
        private final AtomicBoolean closed = new AtomicBoolean();
        private volatile ScheduledFuture<?> future;

        private Retired(String description, Runnable closer) {
            this.description = description;
            this.closer = closer;
        }

        private void close() {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            pending.remove(this);
            try {
                closer.run();
                LOGGER.debug("closed replaced {}", description);
            } catch (RuntimeException e) {
                LOGGER.warn("error closing replaced {}", description, e);
            }
        }
    }
}
