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
package org.apache.hyracks.control.nc.resources;

import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class CleanupUtil {

    private static final Logger LOGGER = LogManager.getLogger();

    private CleanupUtil() {
    }

    /**
     * Runs the clean-up on the executor or, if the executor rejects it, on the calling thread. A stopping node shuts its
     * executor down before its work queue, so the clean-up of a job whose last task ends in between is rejected; it must
     * neither be lost, nor prevent its caller from reporting to the CC that the job was cleaned up. A failure of a
     * clean-up which runs on the calling thread is logged, not thrown, as it would not reach the caller otherwise.
     * <p>
     * As the clean-up may run on the calling thread, the caller should not hold locks the clean-up may contend for.
     */
    public static void executeOrRun(Executor executor, Runnable cleanup) {
        try {
            executor.execute(cleanup);
        } catch (RejectedExecutionException e) {
            LOGGER.debug("executor rejected clean-up; running it on the calling thread", e);
            try {
                cleanup.run();
            } catch (Exception cleanupFailure) {
                LOGGER.warn("failure during clean-up", cleanupFailure);
            }
        }
    }
}
