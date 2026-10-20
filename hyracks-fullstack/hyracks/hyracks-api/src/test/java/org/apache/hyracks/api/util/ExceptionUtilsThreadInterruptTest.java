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
package org.apache.hyracks.api.util;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedByInterruptException;

import org.junit.Test;

/**
 * Covers {@link ExceptionUtils#causedByThreadInterrupt}.
 */
public class ExceptionUtilsThreadInterruptTest {

    @Test
    public void threadInterruptIsFoundAtAnyDepth() {
        assertTrue(ExceptionUtils.causedByThreadInterrupt(wrap(new InterruptedException(), 3)));
        assertTrue(ExceptionUtils.causedByThreadInterrupt(wrap(new ClosedByInterruptException(), 3)));
    }

    /**
     * Socket timeouts are {@link InterruptedIOException}s, which {@link ExceptionUtils#causedByInterrupt} matches, but
     * nothing was interrupted.
     */
    @Test
    public void timeoutIsNotAThreadInterrupt() {
        assertFalse(ExceptionUtils.causedByThreadInterrupt(wrap(new SocketTimeoutException("Read timed out"), 2)));
        assertFalse(ExceptionUtils.causedByThreadInterrupt(new InterruptedIOException("timeout")));
    }

    @Test
    public void threadInterruptSearchEndsOnACycle() {
        RuntimeException a = new RuntimeException("a");
        RuntimeException b = new RuntimeException("b", a);
        a.initCause(b);
        assertFalse(ExceptionUtils.causedByThreadInterrupt(a));
    }

    private static Throwable wrap(Throwable leaf, int levels) {
        Throwable chain = leaf;
        for (int i = 0; i < levels; i++) {
            chain = new RuntimeException("level " + i, chain);
        }
        return chain;
    }
}
