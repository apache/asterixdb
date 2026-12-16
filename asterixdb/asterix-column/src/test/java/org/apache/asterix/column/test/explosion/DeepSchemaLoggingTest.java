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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.Collections;
import java.util.List;

import org.apache.asterix.column.operation.lsm.flush.FlushColumnMetadata;
import org.apache.asterix.column.operation.query.QueryColumnMetadata;
import org.apache.asterix.column.util.SchemaJSONBuilderVisitor;
import org.apache.hyracks.data.std.api.IValueReference;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A schema is rendered to JSON for DEBUG logging whenever a flush changes it. Each object level costs two levels of
 * JSON, so a record nested 500 objects deep used to exceed Jackson's write nesting limit; the exception escaped the
 * flush and failed it. The rendering is now depth-bounded, and the logging cannot fail the flush.
 */
public class DeepSchemaLoggingTest {

    private static final String[] SCHEMA_LOGGERS =
            { FlushColumnMetadata.class.getName(), QueryColumnMetadata.class.getName() };
    private Level[] savedLevels;

    @Before
    public void enableSchemaLogging() {
        savedLevels = new Level[SCHEMA_LOGGERS.length];
        for (int i = 0; i < SCHEMA_LOGGERS.length; i++) {
            savedLevels[i] = LogManager.getLogger(SCHEMA_LOGGERS[i]).getLevel();
            Configurator.setLevel(SCHEMA_LOGGERS[i], Level.DEBUG);
        }
    }

    @After
    public void restoreSchemaLogging() {
        for (int i = 0; i < SCHEMA_LOGGERS.length; i++) {
            Configurator.setLevel(SCHEMA_LOGGERS[i], savedLevels[i]);
        }
    }

    /** {"id": 0, "k0": 0, "deep": {"a": {"a": ... depth levels ... {"leaf": "x"}}}} */
    private static String nested(int depth) {
        StringBuilder sb = new StringBuilder("{\"id\": 0, \"k0\": 0, \"deep\": ");
        for (int i = 0; i < depth; i++) {
            sb.append("{\"a\": ");
        }
        sb.append("{\"leaf\": \"x\"}");
        for (int i = 0; i < depth; i++) {
            sb.append('}');
        }
        return sb.append('}').toString();
    }

    private static int jsonDepth(JsonNode node) {
        int deepest = 0;
        for (JsonNode child : node) {
            deepest = Math.max(deepest, jsonDepth(child));
        }
        return node.isContainerNode() ? deepest + 1 : 0;
    }

    private static boolean hasTruncation(JsonNode node) {
        if (node.path("truncated").asBoolean(false)) {
            return true;
        }
        for (JsonNode child : node) {
            if (hasTruncation(child)) {
                return true;
            }
        }
        return false;
    }

    private static String schemaOf(FlushColumnMetadata md) throws Exception {
        return new SchemaJSONBuilderVisitor(md.getFieldNamesDictionary()).build(md.getRoot());
    }

    @Test
    public void aDeeplyNestedDocumentFlushesAndReadsBack() throws Exception {
        assertTrue("the schema loggers must be at DEBUG for this test to mean anything",
                LogManager.getLogger(FlushColumnMetadata.class).isDebugEnabled());
        ColumnFlushHarness harness = new ColumnFlushHarness();
        int file = harness.createFile();
        FlushColumnMetadata md = harness.freshMetadata(file);
        ColumnFlushHarness.Component component =
                harness.writeComponentWith(md, file, Collections.singletonList(nested(600)));
        // reopening the component deserializes and logs the schema again
        harness.continueMetadata(harness.createFile(), component.serializedMetadata());

        List<IValueReference> records = harness.assembleRecords(component);
        assertEquals(1, records.size());
        ColumnFlushHarness.assertKeysIntact(records);
        assertTrue("the innermost value must survive", ColumnFlushHarness.json(records.get(0)).contains("\"x\""));
    }

    @Test
    public void aDeepSchemaRendersWithinTheDepthBoundAndSaysItWasTruncated() throws Exception {
        ColumnFlushHarness harness = new ColumnFlushHarness();
        int file = harness.createFile();
        FlushColumnMetadata md = harness.freshMetadata(file);
        harness.writeComponentWith(md, file, Collections.singletonList(nested(600)));

        JsonNode schema = new ObjectMapper().readTree(schemaOf(md));
        assertTrue(jsonDepth(schema) <= SchemaJSONBuilderVisitor.MAX_JSON_DEPTH);
        assertTrue("a truncated schema must say so", hasTruncation(schema));
    }

    @Test
    public void aSchemaWithinTheBoundIsRenderedWhole() throws Exception {
        ColumnFlushHarness harness = new ColumnFlushHarness();
        int file = harness.createFile();
        FlushColumnMetadata md = harness.freshMetadata(file);
        harness.writeComponentWith(md, file, Collections.singletonList(nested(128)));

        String schema = schemaOf(md);
        assertFalse(hasTruncation(new ObjectMapper().readTree(schema)));
        assertTrue("the innermost field must be rendered", schema.contains("\"leaf\""));
    }
}
