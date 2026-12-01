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
package org.apache.asterix.app.result;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.apache.asterix.app.result.fields.NcStatementsPrinter;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.lang.common.base.Statement;
import org.apache.asterix.translator.IStatementExecutor.ResultDelivery;
import org.apache.asterix.translator.IStatementExecutor.StatementInfo;
import org.apache.asterix.translator.IStatementExecutor.Stats;
import org.apache.asterix.translator.SessionConfig;
import org.apache.asterix.translator.SessionOutput;
import org.junit.Assert;
import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * The {@value NcStatementsPrinter#FIELD_NAME} array is written field by field rather than serialized, so its braces and
 * separators are the printer's own doing. These tests pin that what it writes parses, and describes each statement.
 */
public class NcStatementsPrinterTest {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Test
    public void everyStatementIsReportedInOrder() throws Exception {
        StatementInfo first = statement(1, Statement.Kind.QUERY);
        StatementInfo second = statement(2, Statement.Kind.CREATE_DATASET);
        JsonNode statements = print(List.of(first, second));

        Assert.assertEquals(statements.toString(), 2, statements.size());
        Assert.assertEquals(statements.toString(), 1, statements.get(0).get("statementId").asInt());
        Assert.assertEquals(statements.toString(), 2, statements.get(1).get("statementId").asInt());
        Assert.assertEquals(statements.toString(), "success", statements.get(0).get("status").asText());
        Assert.assertNotNull(statements.toString(), statements.get(0).get("metrics"));
    }

    /** A failed statement is reported with its own error and outcome, alongside the ones that ran. */
    @Test
    public void aFailedStatementReportsItsError() throws Exception {
        StatementInfo succeeded = statement(1, Statement.Kind.QUERY);
        StatementInfo failed = statement(2, Statement.Kind.QUERY);
        failed.setError(new CompilationException(ErrorCode.PARSE_ERROR, "bad statement"));
        JsonNode statements = print(List.of(succeeded, failed));

        Assert.assertEquals(statements.toString(), "success", statements.get(0).get("status").asText());
        Assert.assertNull(statements.toString(), statements.get(0).get("errors"));
        Assert.assertEquals(statements.toString(), "fatal", statements.get(1).get("status").asText());
        Assert.assertNotNull(statements.toString(), statements.get(1).get("errors"));
    }

    /** The request's own dataverse declaration is not reported and does not shift the numbering. */
    @Test
    public void theRequestsOwnStatementIsNotReported() throws Exception {
        StatementInfo synthetic = statement(0, Statement.Kind.DATAVERSE_DECL);
        StatementInfo sent = statement(1, Statement.Kind.QUERY);
        JsonNode statements = print(List.of(synthetic, sent));

        Assert.assertEquals(statements.toString(), 1, statements.size());
        Assert.assertEquals(statements.toString(), 1, statements.get(0).get("statementId").asInt());
    }

    /** A statement reports the time it waited for its own locks, whatever the statements before it waited. */
    @Test
    public void eachStatementReportsItsOwnLockWaitTime() throws Exception {
        Stats requestStats = new Stats();
        StatementInfo first = statement(1, Statement.Kind.UPSERT);
        requestStats.beginStatement();
        requestStats.addLockWaitTimeNanos(2_000_000_000L);
        first.setStats(requestStats.endStatement());
        // the same wait again, which a figure that is set rather than added to would report as none
        StatementInfo second = statement(2, Statement.Kind.UPSERT);
        requestStats.beginStatement();
        requestStats.addLockWaitTimeNanos(2_000_000_000L);
        second.setStats(requestStats.endStatement());
        StatementInfo third = statement(3, Statement.Kind.QUERY);
        requestStats.beginStatement();
        third.setStats(requestStats.endStatement());
        JsonNode statements = print(List.of(first, second, third));

        Assert.assertEquals(statements.toString(), "2s", statements.get(0).get("metrics").get("lockWaitTime").asText());
        Assert.assertEquals(statements.toString(), "2s", statements.get(1).get("metrics").get("lockWaitTime").asText());
        Assert.assertEquals(statements.toString(), "0ns",
                statements.get(2).get("metrics").get("lockWaitTime").asText());
        Assert.assertEquals(4_000_000_000L, requestStats.getLockWaitTimeNanos());
    }

    /** A statement reports the records it wrote itself: zero for DML that wrote nothing, and nothing for a query. */
    @Test
    public void eachStatementReportsItsOwnMutationCount() throws Exception {
        Stats requestStats = new Stats();
        StatementInfo insert = statement(1, Statement.Kind.INSERT);
        requestStats.beginStatement();
        requestStats.addMutationCount(2);
        insert.setStats(requestStats.endStatement());
        StatementInfo delete = statement(2, Statement.Kind.DELETE);
        requestStats.beginStatement();
        requestStats.addMutationCount(0);
        delete.setStats(requestStats.endStatement());
        StatementInfo query = statement(3, Statement.Kind.QUERY);
        requestStats.beginStatement();
        query.setStats(requestStats.endStatement());
        JsonNode statements = print(List.of(insert, delete, query));

        Assert.assertEquals(statements.toString(), 2, statements.get(0).get("metrics").get("mutationCount").asLong());
        Assert.assertEquals(statements.toString(), 0, statements.get(1).get("metrics").get("mutationCount").asLong());
        Assert.assertNull(statements.toString(), statements.get(2).get("metrics").get("mutationCount"));
        Assert.assertEquals(2, requestStats.getMutationCount());
    }

    /** Two statements that process the same number of objects each report it. */
    @Test
    public void statementsWithEqualMetricsEachReportThem() throws Exception {
        Stats request = new Stats();
        StatementInfo first = queryProcessing(1, request, 10);
        StatementInfo second = queryProcessing(2, request, 10);
        JsonNode statements = print(List.of(first, second));

        Assert.assertEquals(statements.toString(), 10,
                statements.get(0).get("metrics").get("processedObjects").asInt());
        Assert.assertEquals(statements.toString(), 10,
                statements.get(1).get("metrics").get("processedObjects").asInt());
    }

    /** A statement as the executor records it: with the stats of its own that the request kept while it ran. */
    private static StatementInfo queryProcessing(int position, Stats request, long processedObjects) {
        request.beginStatement();
        request.setProcessedObjects(processedObjects);
        StatementInfo statementInfo = new StatementInfo(position, Statement.Kind.QUERY, null, false, false);
        statementInfo.setStats(request.endStatement());
        return statementInfo;
    }

    private static StatementInfo statement(int position, Statement.Kind kind) {
        StatementInfo statementInfo = new StatementInfo(position, kind, null, false, false);
        statementInfo.setStats(new Stats());
        return statementInfo;
    }

    /** The wait for a request thread belongs to the request, so no statement reports it. */
    @Test
    public void noStatementReportsTheRequestQueueTime() throws Exception {
        JsonNode statements = print(List.of(statement(1, Statement.Kind.QUERY)));

        Assert.assertNotNull(statements.toString(), statements.get(0).get("metrics").get("compileTime"));
        Assert.assertNull(statements.toString(), statements.get(0).get("metrics").get("requestQueueTime"));
    }

    /** Prints the statements and returns the array that was written. */
    private static JsonNode print(List<StatementInfo> statements) throws Exception {
        StringWriter out = new StringWriter();
        PrintWriter pw = new PrintWriter(out);
        SessionOutput sessionOutput = new SessionOutput(new SessionConfig(SessionConfig.OutputFormat.CLEAN_JSON), pw);
        new NcStatementsPrinter(null, statements, null, ResultDelivery.IMMEDIATE, sessionOutput, StandardCharsets.UTF_8,
                false, "test-request").print(pw);
        pw.flush();
        JsonNode response = OBJECT_MAPPER.readTree("{\n" + out + "\n}");
        JsonNode statementsField = response.get(NcStatementsPrinter.FIELD_NAME);
        Assert.assertNotNull(out.toString(), statementsField);
        return statementsField;
    }
}
