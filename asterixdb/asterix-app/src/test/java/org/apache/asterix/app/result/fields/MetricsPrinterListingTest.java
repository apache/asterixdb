/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 *
 */
package org.apache.asterix.app.result.fields;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.Set;

import org.apache.asterix.app.result.ResponseMetrics;
import org.junit.Assert;
import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public class MetricsPrinterListingTest {

    @Test
    public void listingIsPrintedOnlyWhereFilesWereListed() throws Exception {
        JsonNode none = print(metrics().setListing(0, 0), null);
        Assert.assertFalse(none.has("listedFiles"));
        Assert.assertFalse(none.has("filteredFiles"));

        JsonNode listed = print(metrics().setListing(12, 0), null);
        Assert.assertEquals(12, listed.get("listedFiles").asLong());
        Assert.assertEquals(0, listed.get("filteredFiles").asLong());

        JsonNode unselected = print(metrics().setListing(12, 3),
                EnumSet.complementOf(EnumSet.of(MetricsPrinter.Metrics.LISTED_FILES_COUNT)));
        Assert.assertFalse(unselected.has("listedFiles"));
        Assert.assertEquals(3, unselected.get("filteredFiles").asLong());
    }

    private static ResponseMetrics metrics() {
        return ResponseMetrics.of(0, 0, 0, 0, 0, 0, 0, 0, 0, Double.NaN, 0, 0, 0, 0);
    }

    private static JsonNode print(ResponseMetrics metrics, Set<MetricsPrinter.Metrics> selected) throws Exception {
        StringWriter out = new StringWriter();
        PrintWriter pw = new PrintWriter(out);
        pw.print("{");
        new MetricsPrinter(metrics, StandardCharsets.UTF_8, selected).print(pw);
        pw.print("}");
        pw.flush();
        return new ObjectMapper().readTree(out.toString()).get(MetricsPrinter.FIELD_NAME);
    }
}
