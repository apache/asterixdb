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
package org.apache.asterix.test.translator;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.asterix.common.api.ICommonRequestParameters;
import org.apache.asterix.common.api.IRequestReference;
import org.apache.asterix.common.dataflow.ICcApplicationContext;
import org.apache.asterix.common.metadata.LockList;
import org.apache.asterix.translator.ClientRequest;
import org.apache.asterix.translator.ResultMetadata;
import org.apache.hyracks.api.client.IHyracksClientConnection;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.api.job.JobStatus;
import org.apache.hyracks.api.job.resource.IJobCapacityController;
import org.apache.hyracks.api.job.resource.IReadOnlyClusterCapacity;
import org.junit.Test;
import org.mockito.Mockito;

import com.fasterxml.jackson.databind.JsonNode;

/** The jobs of a request are all its own: reported and swept together, and the running one cancelled. */
public class ClientRequestTest {

    private static final JobId JOB_1 = new JobId(1);
    private static final JobId JOB_2 = new JobId(2);
    private static final JobId JOB_3 = new JobId(3);

    @Test
    public void cancelAbortsTheUnfinishedJobAndLeavesTheFinishedOnes() throws Exception {
        ClientRequest request = newRequest();
        IHyracksClientConnection hcc = mock(IHyracksClientConnection.class);
        runJob(request, JOB_1, JobStatus.TERMINATED, null);
        request.addJob(JOB_2);
        request.jobStarted(JOB_2);
        request.markCancellable();

        assertTrue(request.cancel(appCtx(hcc)));

        assertEquals(List.of(JOB_2), request.getUnfinishedJobIds());
        verify(hcc).cancelJob(JOB_2);
        verify(hcc, never()).cancelJob(JOB_1);
    }

    /**
     * Between two statements, or while one is compiling, there is no job whose abort would tell the
     * executing thread that the request was cancelled, so it is interrupted and the remaining statements
     * do not run.
     */
    @Test
    public void cancelInterruptsTheExecutorWhenNoJobIsRunning() throws Exception {
        CountDownLatch interrupted = new CountDownLatch(1);
        Thread executor = new Thread(() -> {
            try {
                Thread.sleep(TimeUnit.MINUTES.toMillis(1));
            } catch (InterruptedException e) {
                interrupted.countDown();
            }
        });
        ClientRequest request = newRequestOn(executor);
        request.setStatementPosition(1);
        runJob(request, JOB_1, JobStatus.TERMINATED, null);
        // the next statement has started, and has not submitted its job yet
        request.setStatementPosition(2);
        executor.start();
        request.markCancellable();

        assertTrue(request.cancel(appCtx(mock(IHyracksClientConnection.class))));

        assertTrue("the executor thread was not interrupted", interrupted.await(30, TimeUnit.SECONDS));
    }

    /**
     * Once a statement's job has finished, the statement is done but for committing that job and sending its
     * result. A cancel arriving before the statement gets as far as marking the request uncancellable must be
     * refused, not interrupt the wait for the job: that failed a statement whose job had done its work.
     */
    @Test
    public void cancelIsRefusedOnceTheStatementsJobHasFinished() throws Exception {
        CountDownLatch released = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        Thread executor = new Thread(() -> {
            try {
                released.await();
            } catch (InterruptedException e) {
                interrupted.countDown();
            }
        });
        executor.start();
        ClientRequest request = newRequestOn(executor);
        IHyracksClientConnection hcc = mock(IHyracksClientConnection.class);
        request.setStatementPosition(1);
        request.addJob(JOB_1);
        request.jobStarted(JOB_1);
        // what a statement does once it has submitted its job, before it waits for it
        request.markCancellable();
        request.jobFinished(JOB_1, JobStatus.TERMINATED, null);

        assertFalse(request.cancel(appCtx(hcc)));

        assertFalse(request.isCancelled());
        assertTrue("the statement could not go on to commit its job", request.markUncancellable());
        verify(hcc, never()).cancelJob(JOB_1);
        released.countDown();
        executor.join(TimeUnit.SECONDS.toMillis(30));
        assertEquals("the executor thread was interrupted", 1, interrupted.getCount());
    }

    /**
     * Defensive: a request has at most one unfinished job, its statements running one at a time, and
     * cancel does not rely on that - it aborts each of them and reports the first failure.
     */
    @Test
    public void cancelAbortsEveryUnfinishedJobEvenIfOneFails() throws Exception {
        ClientRequest request = newRequest();
        IHyracksClientConnection hcc = mock(IHyracksClientConnection.class);
        Mockito.doThrow(new IllegalStateException("job 1 cannot be cancelled")).when(hcc).cancelJob(JOB_1);
        request.addJob(JOB_1);
        request.addJob(JOB_2);
        request.markCancellable();

        assertThrows(HyracksDataException.class, () -> request.cancel(appCtx(hcc)));

        verify(hcc).cancelJob(JOB_2);
    }

    /** A job submitted while the request was being cancelled must be cancelled by its caller instead. */
    @Test
    public void aJobSubmittedAfterCancellationIsRejected() throws Exception {
        ClientRequest request = newRequest();
        request.addJob(JOB_1);
        request.markCancellable();
        request.cancel(appCtx(mock(IHyracksClientConnection.class)));

        assertFalse(request.addJob(JOB_2));
    }

    @Test
    public void eachJobKeepsItsOwnPlanAndCompileTime() {
        ClientRequest request = newRequest();
        // what a statement does: compile, then submit
        request.setCompileTimeNanos(1_000_000);
        request.addJob(JOB_1);
        request.setPlan(JOB_1, "plan of statement one");
        request.setCompileTimeNanos(2_000_000);
        request.addJob(JOB_2);
        request.setPlan(JOB_2, "plan of statement two");

        assertEquals(1_000_000, request.getCompileTimeNanos(JOB_1));
        assertEquals(2_000_000, request.getCompileTimeNanos(JOB_2));
        assertEquals("a job of another request has none", 0, request.getCompileTimeNanos(JOB_3));
        // each plan belongs to its statement, so neither of them is the request's
        assertNull("the request has no plan of its own", request.asJson().get("plan"));
        assertEquals("plan of statement one", request.asJson().get("jobs").get(0).get("plan").asText());
        assertEquals("plan of statement two", request.asJson().get("jobs").get(1).get("plan").asText());
    }

    /** The plan of the one job of a single statement is the request's own, as its id is. */
    @Test
    public void thePlanOfASingleStatementIsTheRequestsOwn() {
        ClientRequest request = newRequest();
        request.addJob(JOB_1);
        request.setPlan(JOB_1, "plan of the only statement");

        assertEquals("plan of the only statement", request.asJson().get("plan").asText());
    }

    /**
     * A request of several statements has no plan of its own, whether or not one of them has yet produced a
     * plan: the plan is reported on the statement's job, where it does not appear and then vanish as the
     * next statement compiles its own.
     */
    @Test
    public void aMultiStatementRequestHasNoPlanOfItsOwn() {
        ClientRequest request = newRequest();
        request.setMultiStatement(true);
        request.addJob(JOB_1);
        request.setPlan(JOB_1, "plan of the first statement");

        JsonNode json = request.asJson();
        assertNull("the plan belongs to the statement, not to the request", json.get("plan"));
        assertEquals("plan of the first statement", json.get("jobs").get(0).get("plan").asText());
    }

    /**
     * What identifies a request does not change while a reader watches it: a request of several statements
     * reports no jobId from the moment it is tracked, rather than reporting its first statement's job and
     * dropping it when the second statement submits one.
     */
    @Test
    public void aMultiStatementRequestReportsNoJobIdWhileItsFirstStatementRuns() {
        ClientRequest request = newRequest();
        request.setMultiStatement(true);
        assertTrue("no job has been created yet", request.asJson().get("jobId").isNull());

        request.setStatementPosition(1);
        request.addJob(JOB_1);
        request.jobStarted(JOB_1);
        JsonNode json = request.asJson();
        assertTrue("no one job id is the id of a request of several statements", json.get("jobId").isNull());
        assertEquals("the job the first statement submitted is in the array", JOB_1.toString(),
                json.get("jobs").get(0).get("jobId").asText());

        request.setStatementPosition(2);
        request.addJob(JOB_2);
        assertTrue("and it is still not reported once the second statement runs",
                request.asJson().get("jobId").isNull());
    }

    @Test
    public void onlyJobsWithoutAPendingResultAreSwept() {
        ClientRequest request = newRequest();
        request.addJob(JOB_1);
        request.addJob(JOB_2);
        request.addJob(JOB_3);
        // a handle was handed out for the first and the third only
        request.markResultPending(JOB_1);
        request.markResultPending(JOB_3);

        assertTrue(request.hasPendingResults());
        assertEquals(List.of(JOB_2), request.getJobsWithoutPendingResults());

        request.resultSwept(JOB_1);
        assertTrue("the third statement's result can still be fetched", request.hasPendingResults());

        request.resultSwept(JOB_3);
        assertFalse(request.hasPendingResults());
    }

    @Test
    public void aRequestWithOneJobReportsItFlatAndInTheArray() {
        ClientRequest request = newRequest();
        runJob(request, JOB_1, JobStatus.TERMINATED, null);

        JsonNode json = request.asJson();
        assertEquals("the flat fields are the job's, as they always were", JOB_1.toString(),
                json.get("jobId").asText());
        assertEquals("every request reports its jobs, so a reader has one place", 1, json.get("jobs").size());
        assertEquals(JOB_1.toString(), json.get("jobs").get(0).get("jobId").asText());
    }

    /**
     * A request with several jobs reports them in creation order, each entry carrying the fields the one
     * flat job block carried, the compile time and lock wait of its statement, and no others.
     * The flat fields describe the request, so a later statement's failure is the request's failure.
     */
    @Test
    public void severalJobsAreReportedInOrderWithAFixedSetOfFields() {
        ClientRequest request = newRequest();
        runJob(request, JOB_1, JobStatus.TERMINATED, null);
        runJob(request, JOB_2, JobStatus.FAILURE, List.of(new Exception("statement two failed")));
        assertTrue(request.hasJob(JOB_1));
        assertTrue(request.hasJob(JOB_2));
        assertFalse("a job of another request is not this request's", request.hasJob(JOB_3));

        JsonNode json = request.asJson();
        assertEquals(JOB_1.toString(), json.get("jobs").get(0).get("jobId").asText());
        assertEquals(JOB_2.toString(), json.get("jobs").get(1).get("jobId").asText());
        Set<String> jobFields = Set.of("jobId", "jobCreateTime", "jobStartTime", "jobEndTime", "jobQueueTime",
                "jobStatus", "jobRequiredCPUs", "jobRequiredMemory", "compileTime", "lockWaitTime");
        assertEquals(jobFields, fieldsOf(json.get("jobs").get(0)));
        // a failed job adds its error, as the flat block did
        Set<String> failed = new HashSet<>(jobFields);
        failed.add("error");
        assertEquals(failed, fieldsOf(json.get("jobs").get(1)));

        assertTrue("no one job id describes a request of several", json.get("jobId").isNull());
        assertEquals("a request whose statement failed is a failed request", JobStatus.FAILURE.name(),
                json.get("jobStatus").asText());
        assertEquals("statement two failed", json.get("error").asText());
        assertEquals("statement two failed", json.get("jobs").get(1).get("error").asText());
    }

    /**
     * The flat times span the request: the first job's creation and start, and the last job's end, so that a
     * reader is not told the request ended when its first statement did.
     */
    @Test
    public void theFlatTimesSpanEveryJob() throws Exception {
        ClientRequest request = newRequest();
        runJob(request, JOB_1, JobStatus.TERMINATED, null);
        // so that the two jobs cannot fall in the same millisecond, and the times can be told apart
        Thread.sleep(2);
        runJob(request, JOB_2, JobStatus.TERMINATED, null);

        JsonNode json = request.asJson();
        JsonNode firstJob = json.get("jobs").get(0);
        JsonNode lastJob = json.get("jobs").get(1);
        assertEquals(firstJob.get("jobCreateTime").asText(), json.get("jobCreateTime").asText());
        assertEquals(firstJob.get("jobStartTime").asText(), json.get("jobStartTime").asText());
        assertEquals(lastJob.get("jobEndTime").asText(), json.get("jobEndTime").asText());
    }

    /** A request one of whose jobs has not ended has not ended either, whatever the others did. */
    @Test
    public void theRequestDoesNotEndWhileAJobOfItsHasNot() {
        ClientRequest request = newRequest();
        runJob(request, JOB_1, JobStatus.TERMINATED, null);
        request.addJob(JOB_2);
        request.jobCreated(JOB_2, capacity(1, 172032L), IJobCapacityController.JobSubmissionStatus.EXECUTE);
        request.jobStarted(JOB_2);

        JsonNode json = request.asJson();
        assertEquals(JobStatus.RUNNING.name(), json.get("jobStatus").asText());
        assertNull("a job of the request is still to end", json.get("jobEndTime"));
        assertEquals("the job that did end reports its own end", JobStatus.TERMINATED.name(),
                json.get("jobs").get(0).get("jobStatus").asText());
    }

    /** The jobs run one at a time, so what the request required is the peak of them, not their sum. */
    @Test
    public void theFlatRequirementIsThePeakOfTheJobs() {
        ClientRequest request = newRequest();
        runJob(request, JOB_1, capacity(1, 172032L), JobStatus.TERMINATED, null);
        runJob(request, JOB_2, capacity(4, 688128L), JobStatus.TERMINATED, null);

        JsonNode json = request.asJson();
        assertEquals(4, json.get("jobRequiredCPUs").asInt());
        assertEquals(688128L, json.get("jobRequiredMemory").asLong());
    }

    /**
     * A job says which statement submitted it, as the response says of a statement's own report. Statements
     * that submit no job leave a gap, so a job's position in the array does not identify its statement.
     */
    @Test
    public void aJobSaysWhichStatementSubmittedIt() {
        ClientRequest request = newRequest();
        request.setStatementPosition(1);
        request.addJob(JOB_1);
        // the statements in between submitted no job of their own
        request.setStatementPosition(4);
        request.addJob(JOB_2);

        JsonNode jobs = request.asJson().get("jobs");
        assertEquals(1, jobs.get(0).get("statementId").asInt());
        assertEquals(4, jobs.get(1).get("statementId").asInt());
    }

    /** A job submitted by no statement of the client's - the request's own - says nothing of a statement. */
    @Test
    public void aJobOfNoStatementOfTheClientsSaysNothing() {
        ClientRequest request = newRequest();
        request.addJob(JOB_1);

        assertNull(request.asJson().get("jobs").get(0).get("statementId"));
    }

    private static Set<String> fieldsOf(JsonNode node) {
        Set<String> fields = new HashSet<>();
        node.fieldNames().forEachRemaining(fields::add);
        return fields;
    }

    /** The request reports the compile time of all its statements, and each job that of its own. */
    @Test
    public void theRequestReportsTheCompileTimeOfItsStatements() {
        ClientRequest request = newRequest();
        request.setStatementPosition(1);
        request.setCompileTimeNanos(1_500_000_000L);
        request.addJob(JOB_1);
        request.setStatementPosition(2);
        request.setCompileTimeNanos(500_000_000L);
        request.addJob(JOB_2);

        JsonNode json = request.asJson();
        assertEquals(2.0, json.get("compileTime").asDouble(), 0);
        assertEquals(1.5, json.get("jobs").get(0).get("compileTime").asDouble(), 0);
        assertEquals(0.5, json.get("jobs").get(1).get("compileTime").asDouble(), 0);
        assertEquals("a request that has compiled nothing says so", 0.0,
                newRequest().asJson().get("compileTime").asDouble(), 0);
    }

    /** A statement that submits a job without compiling does not inherit the compile time staged before it. */
    @Test
    public void aStatementThatDoesNotCompileReportsNoCompileTime() {
        ClientRequest request = newRequest();
        request.setStatementPosition(1);
        request.setCompileTimeNanos(1_500_000_000L);
        request.addJob(JOB_1);
        request.setStatementPosition(2);
        request.addJob(JOB_2);

        assertEquals(1_500_000_000L, request.getCompileTimeNanos(JOB_1));
        assertEquals(0, request.getCompileTimeNanos(JOB_2));
        JsonNode json = request.asJson();
        assertEquals(1.5, json.get("compileTime").asDouble(), 0);
        assertEquals(0.0, json.get("jobs").get(1).get("compileTime").asDouble(), 0);
    }

    /** A statement that compiles and submits no job, as an EXPLAIN does, still spent the request's time. */
    @Test
    public void aStatementThatSubmitsNoJobCountsTowardsTheCompileTime() {
        ClientRequest request = newRequest();
        request.setStatementPosition(1);
        request.setCompileTimeNanos(1_500_000_000L);
        request.setStatementPosition(2);
        request.setCompileTimeNanos(500_000_000L);
        request.addJob(JOB_1);

        JsonNode json = request.asJson();
        assertEquals(2.0, json.get("compileTime").asDouble(), 0);
        assertEquals("the job reports its own statement's", 0.5, json.get("jobs").get(0).get("compileTime").asDouble(),
                0);
    }

    /**
     * A job's creation is notified while its submission is still in flight. A request cancelled in between never
     * adopts the job, and its record must still say which statement the job was and what that statement compiled.
     */
    @Test
    public void aJobOfARequestCancelledBeforeAdoptingItReportsItsStatement() throws Exception {
        ClientRequest request = newRequest();
        request.setStatementPosition(1);
        request.setCompileTimeNanos(1_500_000_000L);
        request.markCancellable();
        request.jobCreated(JOB_1, capacity(1, 172032L), IJobCapacityController.JobSubmissionStatus.EXECUTE);
        assertEquals("a listing taken before the job is adopted", 1.5,
                request.asJson().get("jobs").get(0).get("compileTime").asDouble(), 0);
        assertTrue(request.cancel(appCtx(mock(IHyracksClientConnection.class))));
        assertFalse(request.addJob(JOB_1));

        JsonNode job = request.asJson().get("jobs").get(0);
        assertEquals(1.5, job.get("compileTime").asDouble(), 0);
        assertEquals(1, job.get("statementId").asInt());
    }

    /** Each job reports the lock wait of its own statement, a wait after the job was submitted included. */
    @Test
    public void eachJobReportsTheLockWaitOfItsStatement() {
        ClientRequest request = newRequest();
        request.setStatementPosition(1);
        LockList first = new LockList();
        first.setWaitListener(request);
        first.endWait(System.nanoTime() - TimeUnit.SECONDS.toNanos(2));
        request.addJob(JOB_1);
        first.endWait(System.nanoTime() - TimeUnit.SECONDS.toNanos(1));
        request.setStatementPosition(2);
        request.addJob(JOB_2);
        request.setStatementPosition(3);
        LockList third = new LockList();
        third.setWaitListener(request);
        third.endWait(System.nanoTime() - TimeUnit.SECONDS.toNanos(4));
        request.addJob(JOB_3);

        JsonNode json = request.asJson();
        double firstWait = json.get("jobs").get(0).get("lockWaitTime").asDouble();
        assertTrue(String.valueOf(firstWait), firstWait >= 3 && firstWait < 4);
        assertEquals("a statement that did not wait", 0.0, json.get("jobs").get(1).get("lockWaitTime").asDouble(), 0);
        double thirdWait = json.get("jobs").get(2).get("lockWaitTime").asDouble();
        assertTrue(String.valueOf(thirdWait), thirdWait >= 4 && thirdWait < 5);
        double total = json.get("lockWaitTime").asDouble();
        assertTrue("the request reports them all: " + total, total >= 7 && total < 8);
    }

    /** The lock wait is the sum over the statements, and includes a wait that is still under way. */
    @Test
    public void theRequestReportsItsLockWaitWhileItLasts() throws Exception {
        ClientRequest request = newRequest();
        assertEquals(0.0, request.asJson().get("lockWaitTime").asDouble(), 0);
        LockList first = new LockList();
        first.setWaitListener(request);
        first.endWait(System.nanoTime() - TimeUnit.SECONDS.toNanos(2));
        LockList second = new LockList();
        second.setWaitListener(request);
        second.endWait(System.nanoTime() - TimeUnit.SECONDS.toNanos(3));
        double ended = request.asJson().get("lockWaitTime").asDouble();
        assertTrue(String.valueOf(ended), ended >= 5 && ended < 6);

        long start = second.beginWait();
        Thread.sleep(50);
        double waiting = request.asJson().get("lockWaitTime").asDouble();
        assertTrue("a wait under way is counted: " + waiting, waiting >= ended + 0.05);
        second.endWait(start);
        double after = request.asJson().get("lockWaitTime").asDouble();
        assertTrue("and counted once: " + after, after >= waiting && after < waiting + 1);
    }

    /** The wait for a request thread comes with the request's reference, from the node that received it. */
    @Test
    public void theRequestReportsItsQueueWait() {
        IRequestReference requestReference = mock(IRequestReference.class);
        when(requestReference.getUuid()).thenReturn("request-uuid");
        when(requestReference.getQueueWaitNanos()).thenReturn(1_250_000_000L);
        ICommonRequestParameters requestParameters = mock(ICommonRequestParameters.class);
        when(requestParameters.getRequestReference()).thenReturn(requestReference);
        when(requestParameters.getStatement()).thenReturn("select 1;");

        assertEquals(1.25, new ClientRequest(requestParameters).asJson().get("requestQueueTime").asDouble(), 0);
    }

    /** A request that did not arrive over HTTP has no known wait, and reports none rather than zero. */
    @Test
    public void aRequestWithNoKnownQueueWaitReportsNone() {
        IRequestReference requestReference = mock(IRequestReference.class);
        when(requestReference.getUuid()).thenReturn("request-uuid");
        when(requestReference.getQueueWaitNanos()).thenReturn(-1L);
        ICommonRequestParameters requestParameters = mock(ICommonRequestParameters.class);
        when(requestParameters.getRequestReference()).thenReturn(requestReference);
        when(requestParameters.getStatement()).thenReturn("select 1;");

        assertNull(new ClientRequest(requestParameters).asJson().get("requestQueueTime"));
    }

    /** A job can end just as its request is cancelled and archived: its statistics then have no reader. */
    @Test
    public void statisticsArrivingAfterTheRequestIsArchivedAreNotKept() {
        ClientRequest request = newRequest();
        runJob(request, JOB_1, JobStatus.TERMINATED, null);
        request.archived();

        request.setJobStats(JOB_1, new ResultMetadata(null));

        assertNull(request.takeJobStats(JOB_1));
    }

    /** A statement that ends before reading its job's statistics must not leave them on the archived request. */
    @Test
    public void anArchivedRequestKeepsNoJobStatistics() {
        ClientRequest request = newRequest();
        runJob(request, JOB_1, JobStatus.TERMINATED, null);
        request.setJobStats(JOB_1, new ResultMetadata(null));

        request.archived();

        assertNull(request.takeJobStats(JOB_1));
    }

    /** Takes a job through the lifecycle the cluster controller notifies, so every timing is set. */
    private static void runJob(ClientRequest request, JobId jobId, JobStatus status, List<Exception> exceptions) {
        runJob(request, jobId, capacity(1, 172032L), status, exceptions);
    }

    private static void runJob(ClientRequest request, JobId jobId, IReadOnlyClusterCapacity capacity, JobStatus status,
            List<Exception> exceptions) {
        request.addJob(jobId);
        request.jobCreated(jobId, capacity, IJobCapacityController.JobSubmissionStatus.EXECUTE);
        request.jobStarted(jobId);
        request.jobFinished(jobId, status, exceptions);
    }

    private static IReadOnlyClusterCapacity capacity(int cores, long memoryByteSize) {
        IReadOnlyClusterCapacity capacity = mock(IReadOnlyClusterCapacity.class);
        when(capacity.getAggregatedCores()).thenReturn(cores);
        when(capacity.getAggregatedMemoryByteSize()).thenReturn(memoryByteSize);
        return capacity;
    }

    private static ClientRequest newRequest() {
        return newRequestOn(Thread.currentThread());
    }

    private static ClientRequest newRequestOn(Thread requestExecutor) {
        IRequestReference requestReference = mock(IRequestReference.class);
        when(requestReference.getUuid()).thenReturn("request-uuid");
        ICommonRequestParameters requestParameters = mock(ICommonRequestParameters.class);
        when(requestParameters.getRequestReference()).thenReturn(requestReference);
        when(requestParameters.getStatement()).thenReturn("select 1; select 2;");
        // ClientRequest takes its executor from the creating thread
        return new ClientRequest(requestParameters) {
            {
                this.executor = requestExecutor;
            }
        };
    }

    private static ICcApplicationContext appCtx(IHyracksClientConnection hcc) throws HyracksDataException {
        ICcApplicationContext appCtx = mock(ICcApplicationContext.class);
        when(appCtx.getHcc()).thenReturn(hcc);
        return appCtx;
    }
}
