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

import static org.junit.Assert.assertTrue;

import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * A single document far wider than a fast streak collapses at the streak bound as the flush writes it; the flush's
 * pre-pass, which sizes its pages and reserves its column buffers before that write, must count the names past the
 * bound as the map's, not as a column each. One buffer per name asks the pool for more buffers than it holds.
 */
public class WideDocumentReservationTest {
    @Before
    public void configure() {
        CollapseSettings.install();
    }

    @After
    public void restore() {
        CollapseSettings.reset();
    }

    @Test
    public void aVeryWideDocumentReservesOnlyTheColumnsItWrites() throws Exception {
        String doc = wide(1, 100000);
        try (ColumnLsmHarness lsm = new ColumnLsmHarness(128 * 1024)) {
            lsm.insert(List.of(doc));
            lsm.flush();
            int written = lsm.newestSchema().getNumberOfColumns();
            int reserved = lsm.largestReservation();
            assertTrue("the document must collapse: " + written + " columns", written < 2000);
            assertTrue("reserved " + reserved + " buffers for " + written + " written columns", reserved < 2 * written);
            ColumnLsmHarnessTest.assertSameRecords(List.of(doc), lsm.scan());
        }
    }

    /** A second wide document in the same flush, after the node collapsed, reserves no column per name either. */
    @Test
    public void aSecondWideDocumentAfterTheCollapseReservesNoMore() throws Exception {
        List<String> docs = List.of(wide(1, 50000), wide(2, 50000));
        try (ColumnLsmHarness lsm = new ColumnLsmHarness(128 * 1024)) {
            lsm.insert(docs);
            lsm.flush();
            int written = lsm.newestSchema().getNumberOfColumns();
            int reserved = lsm.largestReservation();
            assertTrue("reserved " + reserved + " buffers for " + written + " written columns", reserved < 2 * written);
            ColumnLsmHarnessTest.assertSameRecords(docs, lsm.scan());
        }
    }

    /**
     * The probe itself: a leaf's later tuples get their buffers through tryReserve, beyond what its first reserved, so
     * a probe that saw only reserve would miss every document but a leaf's first. This one starts narrow and ends wide.
     */
    @Test
    public void theProbeSeesTheBuffersOfALeafsLaterTuples() throws Exception {
        List<String> docs = List.of("{\"id\": 1}", wide(2, 900));
        try (ColumnLsmHarness lsm = new ColumnLsmHarness(128 * 1024)) {
            lsm.insert(docs);
            lsm.flush();
            int reserved = lsm.largestReservation();
            assertTrue("held at most " + reserved + " buffers for a document of 900 names", reserved >= 900);
            ColumnLsmHarnessTest.assertSameRecords(docs, lsm.scan());
        }
    }

    /**
     * The names need not arrive in one object: an array's items share a schema node, so a document whose items each
     * carry fewer new names than the bound still mints far more than it into that node, and collapses it as the flush
     * writes the document. The pre-pass must bound the node's names over the whole document, not each item's.
     */
    @Test
    public void anArrayOfObjectsEachUnderTheBoundReservesOnlyTheColumnsItWrites() throws Exception {
        StringBuilder sb = new StringBuilder("{\"id\": 1, \"a\": [");
        for (int item = 1; item <= 40; item++) {
            sb.append(item == 1 ? "{" : ", {");
            for (int k = 1; k <= 900; k++) {
                sb.append(k == 1 ? "" : ", ").append("\"k").append(item).append('_').append(k).append("\": ").append(k);
            }
            sb.append('}');
        }
        String doc = sb.append("]}").toString();
        try (ColumnLsmHarness lsm = new ColumnLsmHarness(128 * 1024)) {
            lsm.insert(List.of(doc));
            lsm.flush();
            int written = lsm.newestSchema().getNumberOfColumns();
            int reserved = lsm.largestReservation();
            assertTrue("the items' node must collapse: " + written + " columns", written < 4000);
            assertTrue("reserved " + reserved + " buffers for " + written + " written columns", reserved < 2 * written);
            ColumnLsmHarnessTest.assertSameRecords(List.of(doc), lsm.scan());
        }
    }

    private static String wide(int id, int keys) {
        StringBuilder sb = new StringBuilder("{\"id\": ").append(id).append(", \"m\": {");
        for (int k = 1; k <= keys; k++) {
            sb.append(k == 1 ? "" : ", ").append("\"k").append(id).append('_').append(k).append("\": ").append(k);
        }
        return sb.append("}}").toString();
    }
}
