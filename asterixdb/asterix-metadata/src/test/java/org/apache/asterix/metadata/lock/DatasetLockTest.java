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
package org.apache.asterix.metadata.lock;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.asterix.common.metadata.DataverseName;
import org.apache.asterix.common.metadata.IMetadataLock;
import org.junit.Assert;
import org.junit.Test;

public class DatasetLockTest {

    private static final long TIMEOUT_MILLIS = TimeUnit.SECONDS.toMillis(10);

    @Test
    public void interruptedExclusiveModifyWaitHoldsNothing() throws Exception {
        DatasetLock lock = newLock();
        lock.lock(IMetadataLock.Mode.EXCLUSIVE_MODIFY);

        AtomicReference<Throwable> waiterFailure = new AtomicReference<>();
        AtomicBoolean interruptKept = new AtomicBoolean();
        Thread waiter = start(() -> {
            try {
                lock.lockInterruptibly(IMetadataLock.Mode.EXCLUSIVE_MODIFY);
                lock.unlock(IMetadataLock.Mode.EXCLUSIVE_MODIFY);
            } catch (Throwable th) {
                waiterFailure.set(th);
                interruptKept.set(Thread.currentThread().isInterrupted());
            }
        });
        awaitParked(waiter);

        waiter.interrupt();
        waiter.join(TIMEOUT_MILLIS);
        Assert.assertFalse("the waiter kept waiting after it was interrupted", waiter.isAlive());
        Assert.assertTrue("expected the wait to end with an InterruptedException, got " + waiterFailure.get(),
                waiterFailure.get() instanceof InterruptedException);
        Assert.assertTrue("the waiter's interrupt status was lost", interruptKept.get());

        lock.unlock(IMetadataLock.Mode.EXCLUSIVE_MODIFY);
        assertNothingHeld(lock);
    }

    @Test
    public void exclusiveModifyByAnInterruptedThreadHoldsNothing() throws Exception {
        DatasetLock lock = newLock();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread taker = start(() -> {
            Thread.currentThread().interrupt();
            try {
                lock.lockInterruptibly(IMetadataLock.Mode.EXCLUSIVE_MODIFY);
                lock.unlock(IMetadataLock.Mode.EXCLUSIVE_MODIFY);
            } catch (Throwable th) {
                failure.set(th);
            }
        });
        taker.join(TIMEOUT_MILLIS);
        Assert.assertFalse("the interrupted thread blocked on a free lock", taker.isAlive());
        Assert.assertTrue("expected an InterruptedException even though the lock is free, got " + failure.get(),
                failure.get() instanceof InterruptedException);
        assertNothingHeld(lock);
    }

    @Test
    public void uninterruptibleExclusiveModifyIgnoresInterrupt() throws Exception {
        DatasetLock lock = newLock();
        lock.lock(IMetadataLock.Mode.EXCLUSIVE_MODIFY);

        AtomicReference<Throwable> waiterFailure = new AtomicReference<>();
        AtomicBoolean interruptKept = new AtomicBoolean();
        Thread waiter = start(() -> {
            try {
                lock.lock(IMetadataLock.Mode.EXCLUSIVE_MODIFY);
                interruptKept.set(Thread.currentThread().isInterrupted());
                lock.unlock(IMetadataLock.Mode.EXCLUSIVE_MODIFY);
            } catch (Throwable th) {
                waiterFailure.set(th);
            }
        });
        awaitParked(waiter);

        // callers outside DML (e.g. suspending active entities) must not be cut short by an interrupt
        waiter.interrupt();
        waiter.join(TimeUnit.SECONDS.toMillis(1));
        Assert.assertTrue("an uninterruptible wait ended on interrupt", waiter.isAlive());

        lock.unlock(IMetadataLock.Mode.EXCLUSIVE_MODIFY);
        waiter.join(TIMEOUT_MILLIS);
        Assert.assertFalse("the waiter never got the lock once it was free", waiter.isAlive());
        Assert.assertNull("the uninterruptible wait failed", waiterFailure.get());
        Assert.assertTrue("the waiter's interrupt status was lost", interruptKept.get());
        assertNothingHeld(lock);
    }

    private static DatasetLock newLock() throws Exception {
        return new DatasetLock(
                MetadataLockKey.createDatasetLockKey("db", DataverseName.createSinglePartName("dv"), "ds"));
    }

    private static Thread start(Runnable runnable) {
        Thread thread = new Thread(runnable);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    /** A writer needs every reader gone, so any lock left held would block it. */
    private static void assertNothingHeld(DatasetLock lock) throws InterruptedException {
        Thread writer = start(() -> {
            try {
                lock.lock(IMetadataLock.Mode.WRITE);
                lock.unlock(IMetadataLock.Mode.WRITE);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        writer.join(TIMEOUT_MILLIS);
        Assert.assertFalse("a lock was left held", writer.isAlive());
    }

    private static void awaitParked(Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MILLIS);
        while (thread.getState() != Thread.State.WAITING) {
            Assert.assertTrue("the waiter never blocked on the lock", System.nanoTime() < deadline);
            TimeUnit.MILLISECONDS.sleep(10);
        }
    }
}
