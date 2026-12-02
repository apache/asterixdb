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
package org.apache.asterix.column.test.explosion;

import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * A flush decides whether a tuple still fits its leaf from the pre-pass's count of the tuple's columns, before it
 * writes the tuple. Page zero must then hold an offset and a filter for every column the write creates, beside every
 * primary key in the leaf. A count below what the write creates lets a leaf already well filled with keys accept a
 * tuple whose columns do not fit, and the flush fails, again on every retry.
 * <p>
 * Each test fills a leaf with small documents and ends it, last in key order, with one whose names the collapse
 * detector routes to a map later than a single burst of new names would, or never.
 */
public class WideDocumentPageZeroTest {
    /**
     * A flush that succeeds here takes about a second; a failing one is retried with backoff for minutes. Generous,
     * for a loaded agent: it bounds only the flush, which is all the watchdog runs through.
     */
    private static final long FAIL_FAST_AFTER_MILLIS = 60_000;

    @Before
    public void configure() {
        CollapseSettings.install();
    }

    @After
    public void restore() {
        CollapseSettings.reset();
    }

    /**
     * The last document repeats the 1,000 names an earlier one minted in m and adds 20,000 more. The recurring names
     * hold off the detector's streak until thousands of the new names have each become a column.
     */
    @Test
    public void aDocumentWithRecurringNamesThatEndsALeafFitsPageZero() throws Exception {
        assertFlushesAndReadsBack(wide(1, 0, 1000), 7000, wide(0, 0, 21000));
    }

    /**
     * The last document's array alternates an item of 1,000 new names with 70 items of a name already known. The quiet
     * items end each streak, so the items' node never collapses and every name becomes a column.
     */
    @Test
    public void anArrayThatNeverCollapsesAndEndsALeafFitsPageZero() throws Exception {
        StringBuilder sb = new StringBuilder("{\"id\": 0, \"a\": [{\"x\": 0}");
        for (int g = 0; g < 10; g++) {
            sb.append(", {");
            for (int k = 0; k < 1000; k++) {
                sb.append(k == 0 ? "" : ", ").append("\"g").append(g).append('_').append(k).append("\": ").append(k);
            }
            sb.append('}');
            for (int q = 0; q < 70; q++) {
                sb.append(", {\"x\": ").append(q).append('}');
            }
        }
        assertFlushesAndReadsBack("{\"id\": 1}", 6000, sb.append("]}").toString());
    }

    /**
     * Flushes {@code firstDoc}, {@code smallDocs} documents of only an id, then {@code lastDoc} (written with id 0, and
     * keyed after the others), all into one leaf, and reads every document back.
     */
    private static void assertFlushesAndReadsBack(String firstDoc, int smallDocs, String lastDoc) throws Exception {
        List<String> docs = new ArrayList<>(smallDocs + 2);
        docs.add(firstDoc);
        for (int id = 2; id <= smallDocs + 1; id++) {
            docs.add("{\"id\": " + id + "}");
        }
        // Last in key order, so it is the tuple whose fit decides the leaf.
        docs.add(lastDoc.replaceFirst("\"id\": 0", "\"id\": " + (smallDocs + 2)));
        Thread test = Thread.currentThread();
        AtomicBoolean done = new AtomicBoolean();
        // A failed flush is retried with exponential backoff, and again as close() deactivates the index. Interrupting
        // the backoff's sleep ends each at once, so a failing flush fails the test in seconds rather than minutes.
        Thread failFast = new Thread(() -> {
            try {
                Thread.sleep(FAIL_FAST_AFTER_MILLIS);
                while (!done.get()) {
                    test.interrupt();
                    Thread.sleep(500);
                }
            } catch (InterruptedException e) {
                // the test is over
            }
        });
        failFast.setDaemon(true);
        try (ColumnLsmHarness lsm = new ColumnLsmHarness(128 * 1024)) {
            lsm.insert(docs);
            failFast.start();
            try {
                lsm.flush();
            } catch (HyracksDataException e) {
                fail("the flush failed: " + rootCause(e));
            }
            // Before the scan, where an interrupt could land in file I/O. A failed flush leaves it running through
            // close(), which retries the flush.
            stop(failFast, done);
            ColumnLsmHarnessTest.assertSameRecords(docs, lsm.scan());
        } finally {
            stop(failFast, done);
        }
    }

    /** Stops {@code failFast} and drops any interrupt it sent, so none reaches the next test. */
    private static void stop(Thread failFast, AtomicBoolean done) {
        done.set(true);
        failFast.interrupt();
        while (failFast.isAlive()) {
            try {
                failFast.join();
            } catch (InterruptedException e) {
                // sent before it saw done
            }
        }
        Thread.interrupted();
    }

    private static Throwable rootCause(Throwable t) {
        while (t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static String wide(int id, int from, int names) {
        StringBuilder sb = new StringBuilder("{\"id\": ").append(id).append(", \"m\": {");
        for (int k = from; k < from + names; k++) {
            sb.append(k == from ? "" : ", ").append("\"k").append(k).append("\": ").append(k);
        }
        return sb.append("}}").toString();
    }
}
