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

import java.nio.charset.Charset;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

import org.apache.asterix.algebra.base.ILangExtension;
import org.apache.asterix.app.message.CancelQueryRequest;
import org.apache.asterix.app.message.CancelQueryResponse;
import org.apache.asterix.app.message.ExecuteStatementRequestMessage;
import org.apache.asterix.app.message.ExecuteStatementResponseMessage;
import org.apache.asterix.app.result.ResponsePrinter;
import org.apache.asterix.app.result.fields.JsonFieldsPrinter;
import org.apache.asterix.app.result.fields.MetricsPrinter;
import org.apache.asterix.app.result.fields.NcResultPrinter;
import org.apache.asterix.app.result.fields.NcStatementsPrinter;
import org.apache.asterix.app.result.fields.SignaturePrinter;
import org.apache.asterix.app.translator.QueryTranslator;
import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.api.IRequestReference;
import org.apache.asterix.common.api.IResponseFieldPrinter;
import org.apache.asterix.common.config.GlobalConfig;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.exceptions.RuntimeDataException;
import org.apache.asterix.common.messaging.api.INCMessageBroker;
import org.apache.asterix.common.messaging.api.MessageFuture;
import org.apache.asterix.common.utils.RequestStatus;
import org.apache.asterix.compiler.provider.ILangCompilationProvider;
import org.apache.asterix.translator.IStatementExecutor;
import org.apache.asterix.translator.ResultProperties;
import org.apache.asterix.translator.SessionOutput;
import org.apache.hyracks.api.application.INCServiceContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.Warning;
import org.apache.hyracks.api.util.ExceptionUtils;
import org.apache.hyracks.http.api.IChannelClosedHandler;
import org.apache.hyracks.http.api.IServletRequest;
import org.apache.hyracks.http.api.IServletResponse;
import org.apache.hyracks.http.server.HttpServer;
import org.apache.hyracks.http.server.InterruptOnCloseHandler;
import org.apache.hyracks.http.server.utils.HttpUtil;
import org.apache.hyracks.ipc.exceptions.IPCException;
import org.apache.hyracks.util.ExitUtil;
import org.apache.logging.log4j.Level;

import io.netty.handler.codec.http.HttpResponseStatus;

/**
 * Query service servlet that can run on NC nodes.
 * Delegates query execution to CC, then serves the result.
 */
public class NCQueryServiceServlet extends QueryServiceServlet {

    /** What a request reports for itself where its statements report the rest. */
    private static final Set<MetricsPrinter.Metrics> REQUEST_METRICS =
            EnumSet.of(MetricsPrinter.Metrics.ELAPSED_TIME, MetricsPrinter.Metrics.EXECUTION_TIME,
                    MetricsPrinter.Metrics.REQUEST_QUEUE_TIME, MetricsPrinter.Metrics.ERROR_COUNT);
    // how long a request that timed out and was cancelled is given to say what it did
    private static final long CANCELLED_REQUEST_RESPONSE_WAIT_MILLIS = TimeUnit.SECONDS.toMillis(5);

    public NCQueryServiceServlet(ConcurrentMap<String, Object> ctx, String[] paths, IApplicationContext appCtx,
            ILangExtension.Language queryLanguage, ILangCompilationProvider compilationProvider,
            Function<IServletRequest, Map<String, String>> optionalParamProvider) {
        super(ctx, paths, appCtx, queryLanguage, compilationProvider, null, null, optionalParamProvider);
    }

    @Override
    protected void executeStatement(IServletRequest request, IRequestReference requestReference, String statementsText,
            SessionOutput sessionOutput, ResultProperties resultProperties,
            IStatementExecutor.StatementProperties statementProperties, IStatementExecutor.Stats stats,
            QueryServiceRequestParameters param, RequestExecutionState executionState,
            Map<String, String> optionalParameters, Map<String, byte[]> statementParameters,
            ResponsePrinter responsePrinter, List<Warning> warnings) throws Exception {
        ensureOptionalParameters(optionalParameters);
        // Running on NC -> send 'execute' message to CC
        INCServiceContext ncCtx = (INCServiceContext) serviceCtx;
        INCMessageBroker ncMb = (INCMessageBroker) ncCtx.getMessageBroker();
        final IStatementExecutor.ResultDelivery delivery = resultProperties.getDelivery();
        ExecuteStatementResponseMessage responseMsg;
        MessageFuture responseFuture = ncMb.registerMessageFuture();
        final String handleUrl;
        if (!param.isIncludeHost()) {
            handleUrl = getHandleUrl(param.getPath(), delivery);
        } else {
            handleUrl = getHandleUrl(param.getHost(), param.getPath(), delivery);
        }
        try {
            long timeout = param.getTimeout();
            int stmtCategoryRestrictionMask = org.apache.asterix.app.translator.RequestParameters
                    .getStatementCategoryRestrictionMask(param.isReadOnly());
            ExecuteStatementRequestMessage requestMsg = createRequestMessage(request, requestReference, statementsText,
                    sessionOutput, resultProperties, param, optionalParameters, statementParameters, ncCtx,
                    responseFuture, queryLanguage, handleUrl, stmtCategoryRestrictionMask, false);
            executionState.start();
            try {
                ncMb.sendMessageToPrimaryCC(requestMsg);
            } catch (IPCException e) {
                // the request never reached the CC, e.g. because it is down or restarting
                throw new RuntimeDataException(ErrorCode.REJECT_CC_UNREACHABLE, e);
            }
            try {
                responseMsg = (ExecuteStatementResponseMessage) responseFuture.get(timeout, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                cancelQuery(ncMb, ncCtx.getNodeId(), requestReference.getUuid(), param.getClientContextID(), e, false,
                        "interrupt");
                if (ExitUtil.isExiting()) {
                    // the CC's answer can no longer reach this node, which may be restarting on its own
                    throw new RuntimeDataException(ErrorCode.REJECT_NODE_RESTARTING, e);
                }
                throw e;
            } catch (TimeoutException exception) {
                RuntimeDataException hde = new RuntimeDataException(ErrorCode.REQUEST_TIMEOUT);
                hde.addSuppressed(exception);
                // cancel query
                boolean cancelled = cancelQuery(ncMb, ncCtx.getNodeId(), requestReference.getUuid(),
                        param.getClientContextID(), hde, true, "timeout");
                updateStatsFromCC(stats, awaitStoppedRequest(responseFuture, cancelled));
                throw hde;
            }
            executionState.end();
        } finally {
            ncMb.deregisterMessageFuture(responseFuture.getFutureId());
        }
        handleResponse(request, requestReference, responseMsg, sessionOutput, delivery, statementProperties, stats,
                param, executionState, responsePrinter, warnings);
    }

    /**
     * Takes up the CC's answer to a request: throws the request's error, if it failed, and otherwise queues what the
     * response prints. Separate from {@link #executeStatement} so that a test can hand it an answer.
     */
    protected void handleResponse(IServletRequest request, IRequestReference requestReference,
            ExecuteStatementResponseMessage responseMsg, SessionOutput sessionOutput,
            IStatementExecutor.ResultDelivery delivery, IStatementExecutor.StatementProperties statementProperties,
            IStatementExecutor.Stats stats, QueryServiceRequestParameters param, RequestExecutionState executionState,
            ResponsePrinter responsePrinter, List<Warning> warnings) throws Exception {
        updatePropertiesFromCC(statementProperties, responseMsg);
        // before the error is thrown: a request that failed reports what it did up to the failure
        updateStatsFromCC(stats, responseMsg);
        boolean perStatement = useMultiStatementResponse(responseMsg);
        IStatementExecutor.ResultMetadata metadata = responseMsg.getMetadata();
        if (metadata != null) {
            // kept before an error is thrown, so that a failed request reports them too, as does one reported
            // statement by statement: they belong to the request, whose footers print them
            executionState.setResponseFields(metadata.getResponseFields());
            executionState.setResponseMetrics(metadata.getResponseMetrics());
        }
        Throwable err = responseMsg.getError();
        // reported one by one, a failure belongs to its statement, so long as another statement did run
        if (err != null && (!perStatement || !anyStatementSucceeded(responseMsg))) {
            if (err instanceof Error) {
                throw (Error) err;
            } else if (err instanceof Exception) {
                throw (Exception) err;
            } else {
                throw new Exception(err.toString(), err);
            }
        }
        // if the was no error, we can set the result status to success
        if (delivery == IStatementExecutor.ResultDelivery.ASYNC && !isOldApi(request)) {
            executionState.setStatus(ResultStatus.SUCCESS, HttpResponseStatus.ACCEPTED);
        } else {
            executionState.setStatus(ResultStatus.SUCCESS, HttpResponseStatus.OK);
        }
        if (perStatement) {
            responsePrinter.addResultPrinter(newStatementsPrinter(responseMsg, delivery, sessionOutput,
                    HttpUtil.getPreferredCharset(request), param.isSignature() && !param.isParseOnly(),
                    param.isIncludeHost() ? null : requestReference.getUuid()));
            // kept for the footers, which report what belongs to the request rather than to a statement
            executionState.setStatements(statementsOf(responseMsg));
        } else {
            if (hasResult(responseMsg) && !executionState.getResponseFields().isEmpty()) {
                // ahead of a result that may be long, rather than after it in the footers
                responsePrinter.addResultPrinter(new JsonFieldsPrinter(executionState.getResponseFields()));
                executionState.setResponseFieldsPrintedWithResult(true);
            }
            if (param.isSignature() && delivery != IStatementExecutor.ResultDelivery.ASYNC && !param.isParseOnly()) {
                responsePrinter.addResultPrinter(SignaturePrinter.newInstance(responseMsg.getExecutionPlans()));
            }
            if (hasResult(responseMsg)) {
                responsePrinter.addResultPrinter(
                        new NcResultPrinter(appCtx, responseMsg, getResultSet(), delivery, sessionOutput, stats));
            }
            warnings.addAll(responseMsg.getWarnings());
            buildResponseResults(responsePrinter, sessionOutput, responseMsg.getExecutionPlans(), warnings,
                    executionState);
        }
    }

    /** Where each statement reports what it produced, the request reports only what is its own. */
    @Override
    protected Set<MetricsPrinter.Metrics> requestMetrics(RequestExecutionState executionState) {
        return executionState.getStatements().isEmpty() ? super.requestMetrics(executionState) : REQUEST_METRICS;
    }

    /**
     * Whether to report this request statement by statement. Off here deliberately: this service has always accepted
     * several statements, so clients rely on the response it already returns. A deployment that rejected them can turn
     * it on with {@link #hasMultipleStatements}.
     */
    protected boolean useMultiStatementResponse(ExecuteStatementResponseMessage responseMsg) {
        return false;
    }

    /**
     * Whether the request carried more than one statement of the client's own. {@code USE}, {@code SET} and
     * {@code DECLARE FUNCTION} get an entry of their own but are not counted, as in the rejection path.
     */
    protected static boolean hasMultipleStatements(ExecuteStatementResponseMessage responseMsg) {
        return statementsOf(responseMsg).stream().filter(statement -> statement.getKind() != null
                && QueryTranslator.isNotAllowedMultiStatement(statement.getKind())).count() > 1;
    }

    /** Overridable so that a deployment can report the statements in a form of its own. */
    protected IResponseFieldPrinter newStatementsPrinter(ExecuteStatementResponseMessage responseMsg,
            IStatementExecutor.ResultDelivery delivery, SessionOutput sessionOutput, Charset resultCharset,
            boolean printSignature, String requestId) throws Exception {
        return new NcStatementsPrinter(appCtx, statementsOf(responseMsg), getResultSet(), delivery, sessionOutput,
                resultCharset, printSignature, requestId);
    }

    /** The client's statements as the CC reported them; the request's own dataverse declaration is not one. */
    protected static List<IStatementExecutor.StatementInfo> statementsOf(ExecuteStatementResponseMessage responseMsg) {
        IStatementExecutor.ResultMetadata metadata = responseMsg.getMetadata();
        if (metadata == null) {
            return Collections.emptyList();
        }
        return metadata.getStatements().stream().filter(statement -> statement.getPosition() > 0).toList();
    }

    /** Whether any statement ran, which decides whether the request reports a failure of its own. */
    private static boolean anyStatementSucceeded(ExecuteStatementResponseMessage responseMsg) {
        return statementsOf(responseMsg).stream().anyMatch(statement -> statement.getError() == null);
    }

    protected void ensureOptionalParameters(Map<String, String> optionalParameters) throws HyracksDataException {

    }

    protected ExecuteStatementRequestMessage createRequestMessage(IServletRequest request,
            IRequestReference requestReference, String statementsText, SessionOutput sessionOutput,
            ResultProperties resultProperties, QueryServiceRequestParameters param,
            Map<String, String> optionalParameters, Map<String, byte[]> statementParameters, INCServiceContext ncCtx,
            MessageFuture responseFuture, ILangExtension.Language queryLanguage, String handleUrl,
            int stmtCategoryRestrictionMask, boolean forceDropDataset) {
        ExecuteStatementRequestMessage requestMessage = new ExecuteStatementRequestMessage(ncCtx.getNodeId(),
                responseFuture.getFutureId(), queryLanguage, statementsText, sessionOutput.config(),
                resultProperties.getNcToCcResultProperties(), param.getClientContextID(), param.getDataverse(),
                handleUrl, optionalParameters, statementParameters, param.isMultiStatement(), param.getProfileType(),
                stmtCategoryRestrictionMask, requestReference, forceDropDataset);
        requestMessage.setSQLCompatMode(param.isSQLCompatMode());
        requestMessage.setSkipQueryPlanCache(param.isSkipQueryPlanCache());
        return requestMessage;
    }

    /**
     * The CC answers a request once it has stopped, and the answer carries what the request did until then. A
     * request that was cancelled stops shortly, so its answer is waited for, briefly: the client has already
     * waited for as long as it asked to.
     *
     * @return the CC's answer to the request, null if there is none yet
     */
    private static ExecuteStatementResponseMessage awaitStoppedRequest(MessageFuture responseFuture,
            boolean cancelled) {
        try {
            long waitMillis = cancelled ? CANCELLED_REQUEST_RESPONSE_WAIT_MILLIS : 0;
            return (ExecuteStatementResponseMessage) responseFuture.get(waitMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            // the request has not stopped yet, so it reports nothing of what it did
        }
        return null;
    }

    /** @return true if the CC confirmed that it cancelled the request */
    private boolean cancelQuery(INCMessageBroker messageBroker, String nodeId, String uuid, String clientContextID,
            Exception exception, boolean wait, String reason) {
        if (uuid == null && clientContextID == null) {
            return false;
        }
        MessageFuture cancelQueryFuture = messageBroker.registerMessageFuture();
        try {
            CancelQueryRequest cancelQueryMessage =
                    new CancelQueryRequest(nodeId, cancelQueryFuture.getFutureId(), uuid, clientContextID);
            // TODO(mblow): multicc -- need to send cancellation to the correct cc
            LOGGER.info("Cancelling query with uuid:{}, clientContextID:{} due to {}", uuid, clientContextID, reason);
            messageBroker.sendMessageToPrimaryCC(cancelQueryMessage);
            if (wait) {
                CancelQueryResponse response = (CancelQueryResponse) cancelQueryFuture.get(
                        ExecuteStatementRequestMessage.DEFAULT_QUERY_CANCELLATION_WAIT_MILLIS, TimeUnit.MILLISECONDS);
                return response.getStatus() == RequestStatus.SUCCESS;
            }
        } catch (Exception e) {
            exception.addSuppressed(e);
        } finally {
            messageBroker.deregisterMessageFuture(cancelQueryFuture.getFutureId());
        }
        return false;
    }

    @Override
    protected void handleExecuteStatementException(Throwable t, RequestExecutionState executionState,
            QueryServiceRequestParameters param, IServletResponse response) {
        if (t instanceof TimeoutException // TODO(mblow): I don't think t can ever been an instance of TimeoutException
                || ExceptionUtils.matchingCause(t, candidate -> candidate instanceof IPCException)) {
            GlobalConfig.ASTERIX_LOGGER.log(Level.WARN, t.toString(), t);
            executionState.setStatus(ResultStatus.FAILED, HttpResponseStatus.SERVICE_UNAVAILABLE);
        } else {
            super.handleExecuteStatementException(t, executionState, param, response);
        }
    }

    @Override
    public IChannelClosedHandler getChannelClosedHandler(HttpServer server) {
        return InterruptOnCloseHandler.INSTANCE;
    }

    private static boolean hasResult(ExecuteStatementResponseMessage responseMsg) {
        return !responseMsg.getMetadata().getResultSets().isEmpty() || !responseMsg.getResult().isEmpty();
    }

    private static void updateStatsFromCC(IStatementExecutor.Stats stats, ExecuteStatementResponseMessage responseMsg) {
        IStatementExecutor.Stats responseStats = responseMsg != null ? responseMsg.getStats() : null;
        if (responseStats == null) {
            // a request the CC rejected, or whose response it could not send, ran nothing
            return;
        }
        stats.setJobProfile(responseStats.getJobProfile());
        stats.setProcessedObjects(responseStats.getProcessedObjects());
        if (responseStats.getMutationCount() >= 0) {
            stats.addMutationCount(responseStats.getMutationCount());
        }
        stats.addLockWaitTimeNanos(responseStats.getLockWaitTimeNanos());
        stats.addListing(responseStats.getListedFiles(), responseStats.getFilteredFiles());
        stats.addSpill(responseStats.getSpillBytesWritten(), responseStats.getSpillBytesRead());
        stats.updateTotalWarningsCount(responseStats.getTotalWarningsCount());
        stats.setCompileTimeNanos(responseStats.getCompileTimeNanos());
        stats.setQueueWaitTimeNanos(responseStats.getQueueWaitTimeNanos());
        stats.setBufferCacheHitRatio(responseStats.getBufferCacheHitRatio());
        stats.setBufferCachePageReadCount(responseStats.getBufferCachePageReadCount());
        stats.setCloudReadRequestsCount(responseStats.getCloudReadRequestsCount());
        stats.setCloudPagesReadCount(responseStats.getCloudPagesReadCount());
        stats.setCloudPagesPersistedCount(responseStats.getCloudPagesPersistedCount());
        stats.setCachedPlan(responseStats.isCachedPlan());
    }

    private static void updatePropertiesFromCC(IStatementExecutor.StatementProperties statementProperties,
            ExecuteStatementResponseMessage responseMsg) {
        IStatementExecutor.StatementProperties responseStmtProps = responseMsg.getStatementProperties();
        if (responseStmtProps != null) {
            statementProperties.setKind(responseStmtProps.getKind());
            statementProperties.setName(responseStmtProps.getName());
            statementProperties.setQueryFlags(responseStmtProps.isExplain(), responseStmtProps.isAdvise());
            statementProperties.setCategories(responseStmtProps.getCategories());
        }
    }
}
