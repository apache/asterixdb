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
package org.apache.asterix.common.metadata;

/**
 * Told of each wait for a lock taken through a {@link LockList}, on the thread that waits. It hears of a wait
 * as it starts, so that it can report one that is still under way.
 * <p>
 * A lock list is used by one thread at a time, and so is its listener: a wait ends before the next one starts,
 * and an implementation need not guard against two calls at once.
 */
public interface ILockWaitListener {

    /**
     * @param startNanos
     *            the {@link System#nanoTime()} at which the wait started
     */
    void lockWaitStarted(long startNanos);

    /**
     * @param startNanos
     *            what {@link #lockWaitStarted} was given for the wait that is over
     * @param endNanos
     *            the {@link System#nanoTime()} at which it ended
     */
    void lockWaitEnded(long startNanos, long endNanos);
}
