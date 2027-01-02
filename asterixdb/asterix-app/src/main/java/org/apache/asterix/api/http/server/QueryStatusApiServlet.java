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
package org.apache.asterix.api.http.server;

import java.io.PrintWriter;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.asterix.app.result.ResponseMetrics;
import org.apache.asterix.app.result.ResponsePrinter;
import org.apache.asterix.app.result.ResultHandle;
import org.apache.asterix.app.result.ResultReader;
import org.apache.asterix.app.result.fields.CreatedAtPrinter;
import org.apache.asterix.app.result.fields.MetricsPrinter;
import org.apache.asterix.app.result.fields.PartitionInfoPrinter;
import org.apache.asterix.app.result.fields.ResultCountPrinter;
import org.apache.asterix.app.result.fields.ResultHandlePrinter;
import org.apache.asterix.app.result.fields.StatusPrinter;
import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.api.IClientRequest;
import org.apache.asterix.common.dataflow.ICcApplicationContext;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.exceptions.RuntimeDataException;
import org.apache.asterix.translator.ClientRequest;
import org.apache.asterix.translator.ResultMetadata;
import org.apache.asterix.translator.SessionOutput;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.api.result.ResultJobRecord;
import org.apache.hyracks.control.cc.ClusterControllerService;
import org.apache.hyracks.control.cc.job.JobRun;
import org.apache.hyracks.http.api.IServletRequest;
import org.apache.hyracks.http.api.IServletResponse;
import org.apache.hyracks.http.server.utils.HttpUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import io.netty.handler.codec.http.HttpResponseStatus;

public class QueryStatusApiServlet extends AbstractQueryApiServlet {
    private static final Logger LOGGER = LogManager.getLogger();

    public QueryStatusApiServlet(ConcurrentMap<String, Object> ctx, IApplicationContext appCtx, String... paths) {
        super(appCtx, ctx, paths);
    }

    @Override
    protected void get(IServletRequest request, IServletResponse response) throws Exception {
        final String strHandle = localPath(request);
        final ResultHandle handle = parseAndValidateHandle(request, response);
        if (handle == null) {
            return; // Response status already set in parseAndValidateHandle
        }
        boolean uriMode = handle.getRequestId() != null;
        ResultReader resultReader = new ResultReader(getResultSet(), handle.getJobId(), handle.getResultSetId());
        final ResultJobRecord.Status resultReaderStatus = resultReader.getStatus();
        if (resultReaderStatus == null) {
            LOGGER.info("No results for: \"{}\"", strHandle);
            response.setStatus(HttpResponseStatus.NOT_FOUND);
            return;
        }
        ResultStatus resultStatus = resultStatus(resultReaderStatus);
        RequestExecutionState executionState = new RequestExecutionState();
        HttpUtil.setContentType(response, HttpUtil.ContentType.APPLICATION_JSON, request);
        // Always return 200 OK for valid status requests irrespective of the result status.
        response.setStatus(HttpResponseStatus.OK);
        final PrintWriter resultWriter = response.writer();
        SessionOutput sessionOutput = new SessionOutput(resultWriter);
        ResponsePrinter printer = new ResponsePrinter(sessionOutput);
        printer.begin();
        printer.addHeaderPrinter(new StatusPrinter(resultStatus));
        printer.printHeaders();
        ResultMetadata metadata = null;
        if (uriMode || resultStatus == ResultStatus.SUCCESS) {
            metadata = (ResultMetadata) resultReader.getMetadata();
        }
        switch (resultStatus) {
            case SUCCESS -> {
                if (metadata != null) {
                    handleSuccessfulResult(request, strHandle, uriMode, printer, resultReader, metadata);
                }
            }
            case TIMEOUT -> handleTimeout(handle, executionState, printer, response);
            case FATAL, FAILED -> handleFailure(handle, executionState, printer, response, resultReaderStatus);
            case QUEUED, RUNNING -> {}
        }
        printer.printResults();
        if (uriMode) {
            printMetricsAndFooters(printer, metadata, request, handle.getRequestId(), handle.getJobId(), resultStatus);
        }
        printer.end();
        if (response.writer().checkError()) {
            LOGGER.warn("the status of {} was not written in full; the client has most likely disconnected or"
                    + " stopped reading it", handle.getRequestId());
        }
    }

    private void handleSuccessfulResult(IServletRequest request, String strHandle, boolean uriMode,
            ResponsePrinter printer, ResultReader resultReader, ResultMetadata metadata) throws HyracksDataException {
        String servletPath = servletPath(request).replace("status", "result");
        String resHandle;
        if (uriMode) {
            resHandle = servletPath + strHandle;
        } else {
            resHandle = "http://" + host(request) + servletPath + strHandle;
        }
        printer.addResultPrinter(new ResultHandlePrinter(resHandle));
        if (uriMode) {
            printer.addResultPrinter(new ResultCountPrinter(metadata.getResultCount()));
            printer.addResultPrinter(new PartitionInfoPrinter(resultReader.getResultSetReader().getResultRecords(),
                    resHandle, metadata.isResultSetOrdered()));
        }
    }

    private void handleTimeout(ResultHandle handle, RequestExecutionState executionState, ResponsePrinter printer,
            IServletResponse response) {
        RuntimeDataException hde = new RuntimeDataException(ErrorCode.REQUEST_TIMEOUT);
        hde.addSuppressed(new TimeoutException());
        handleExecuteStatementException(hde, executionState, handle.getRequestId(), null, response);
        requestFailed(hde, printer, executionState);
    }

    private void handleFailure(ResultHandle handle, RequestExecutionState executionState, ResponsePrinter printer,
            IServletResponse response, ResultJobRecord.Status resultReaderStatus) {
        Exception ex = extractException(resultReaderStatus);
        if (ex != null) {
            handleExecuteStatementException(ex, executionState, handle.getRequestId(), null, response);
            requestFailed(ex, printer, executionState);
        }
    }

    ResultStatus resultStatus(ResultJobRecord.Status status) {
        switch (status.getState()) {
            case IDLE:
                return ResultStatus.QUEUED;
            case RUNNING:
                return ResultStatus.RUNNING;
            case SUCCESS:
                return ResultStatus.SUCCESS;
            case FAILED:
                return ResultStatus.FAILED;
            case TIMEOUT:
                return ResultStatus.TIMEOUT;
            default:
                return ResultStatus.FATAL;
        }
    }

    Exception extractException(ResultJobRecord.Status status) {
        switch (status.getState()) {
            case FAILED:
                List<Exception> exceptions = status.getExceptions();
                if (exceptions != null && !exceptions.isEmpty()) {
                    return exceptions.get(0);
                }
                return null;
            default:
                return null;
        }
    }

    private void printMetricsAndFooters(ResponsePrinter printer, ResultMetadata metadata, IServletRequest request,
            String requestId, JobId jobId, ResultStatus status) throws HyracksDataException {
        if (metadata != null && status != ResultStatus.QUEUED && status != ResultStatus.RUNNING) {
            printMetricsWithResultMetadata(printer, request, metadata);
        } else {
            printMetricsWithoutResultMetadata(printer, request, requestId, jobId, status);
        }
        printer.printFooters();
    }

    public void printMetricsWithResultMetadata(ResponsePrinter printer, IServletRequest request,
            ResultMetadata metadata) {
        //TODO: check elapsedTime calculation.
        ResponseMetrics metrics =
                ResponseMetrics
                        .of(metadata.getCompileTimeNanos() + metadata.getQueueWaitTimeNanos()
                                + metadata.getJobDuration(), metadata.getJobDuration(), 0, 0,
                                metadata.getProcessedObjects(), 0, metadata.getTotalWarningsCount(),
                                metadata.getCompileTimeNanos(), metadata.getQueueWaitTimeNanos(), 0, 0, 0, 0, 0)
                        .setListing(metadata.getListedFiles(), metadata.getFilteredFiles())
                        .setSpill(metadata.getSpillBytesWritten(), metadata.getSpillBytesRead());
        printer.addFooterPrinter(new MetricsPrinter(metrics, HttpUtil.getPreferredCharset(request),
                Set.of(MetricsPrinter.Metrics.ELAPSED_TIME, MetricsPrinter.Metrics.EXECUTION_TIME,
                        MetricsPrinter.Metrics.QUEUE_WAIT_TIME, MetricsPrinter.Metrics.COMPILE_TIME,
                        MetricsPrinter.Metrics.WARNING_COUNT, MetricsPrinter.Metrics.ERROR_COUNT,
                        MetricsPrinter.Metrics.PROCESSED_OBJECTS_COUNT, MetricsPrinter.Metrics.LISTED_FILES_COUNT,
                        MetricsPrinter.Metrics.FILTERED_FILES_COUNT, MetricsPrinter.Metrics.SPILL_BYTES_WRITTEN,
                        MetricsPrinter.Metrics.SPILL_BYTES_READ)));
        printer.addFooterPrinter(new CreatedAtPrinter(metadata.getCreateTimeMillis()));
    }

    public void printMetricsWithoutResultMetadata(ResponsePrinter printer, IServletRequest request, String requestId,
            JobId jobId, ResultStatus status) throws HyracksDataException {
        try {
            ClusterControllerService ccs = (ClusterControllerService) appCtx.getServiceContext().getControllerService();
            JobRun run = ccs.getJobManager().get(jobId);
            Optional<IClientRequest> clientRequestOpt =
                    ((ICcApplicationContext) appCtx).getRequestTracker().getAsyncOrDeferredRequest(requestId);

            long requestTimeMillis = 0;
            long compileTimeNanos = 0;
            long elapsedTimeMillis = 0;
            if (clientRequestOpt.isPresent()) {
                ClientRequest clientRequest = (ClientRequest) clientRequestOpt.get();
                requestTimeMillis = clientRequest.getRequestTimeMillis();
                compileTimeNanos = clientRequest.getCompileTimeNanos(jobId);
                elapsedTimeMillis = clientRequest.getElapsedTimeMillis();
            }
            // the request is kept for longer than its finished job, whose times are then unknown
            long jobCreateTimeMillis = run != null ? run.getCreateTime() : 0;
            long jobStartTimeMillis = run != null ? run.getStartTime() : 0;
            long queueWaitTimeMillis = run != null ? run.getQueueWaitTime() : 0;
            printMetricsWithoutMetadata(printer, request, status, requestTimeMillis, compileTimeNanos,
                    elapsedTimeMillis, jobCreateTimeMillis, jobStartTimeMillis, queueWaitTimeMillis);
        } catch (Exception e) {
            throw HyracksDataException.create(e);
        }
    }

    protected void printMetricsWithoutMetadata(ResponsePrinter printer, IServletRequest request, ResultStatus status,
            long requestTimeMillis, long compileTimeNanos, long elapsedTimeMillis, long jobCreateTimeMillis,
            long jobStartTimeMillis, long queueWaitTimeMillis) {
        long currentTime = System.currentTimeMillis();
        long elapsedTimeNanos = TimeUnit.MILLISECONDS.toNanos(elapsedTimeMillis);
        long executionTimeNanos = status == ResultStatus.RUNNING ? elapsedTimeNanos : 0;

        ResponseMetrics metrics = ResponseMetrics.of(elapsedTimeNanos, executionTimeNanos, 0, 0, 0, 0, 0,
                compileTimeNanos, TimeUnit.MILLISECONDS.toNanos(queueWaitTimeMillis), 0, 0, 0, 0, 0);

        printer.addFooterPrinter(new MetricsPrinter(metrics, HttpUtil.getPreferredCharset(request),
                Set.of(MetricsPrinter.Metrics.ELAPSED_TIME, MetricsPrinter.Metrics.EXECUTION_TIME,
                        MetricsPrinter.Metrics.QUEUE_WAIT_TIME, MetricsPrinter.Metrics.COMPILE_TIME)));
        printer.addFooterPrinter(new CreatedAtPrinter(requestTimeMillis));
    }
}
