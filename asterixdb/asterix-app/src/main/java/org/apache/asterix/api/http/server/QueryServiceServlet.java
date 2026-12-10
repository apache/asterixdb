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

import static org.apache.asterix.common.exceptions.ErrorCode.NO_STATEMENT_PROVIDED;

import java.io.IOException;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;

import org.apache.asterix.algebra.base.ILangExtension;
import org.apache.asterix.app.result.ExecutionWarning;
import org.apache.asterix.app.result.ResponseMetrics;
import org.apache.asterix.app.result.ResponsePrinter;
import org.apache.asterix.app.result.fields.CachedPlanPrinter;
import org.apache.asterix.app.result.fields.ClientContextIdPrinter;
import org.apache.asterix.app.result.fields.JsonFieldsPrinter;
import org.apache.asterix.app.result.fields.MetricsPrinter;
import org.apache.asterix.app.result.fields.ParseOnlyResultPrinter;
import org.apache.asterix.app.result.fields.PlansPrinter;
import org.apache.asterix.app.result.fields.ProfilePrinter;
import org.apache.asterix.app.result.fields.RequestIdPrinter;
import org.apache.asterix.app.result.fields.StatusPrinter;
import org.apache.asterix.app.result.fields.TypePrinter;
import org.apache.asterix.app.result.fields.WarningsPrinter;
import org.apache.asterix.app.translator.QueryTranslator;
import org.apache.asterix.app.translator.RequestParameters;
import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.api.IClusterManagementWork;
import org.apache.asterix.common.api.ICodedMessage;
import org.apache.asterix.common.api.IReceptionist;
import org.apache.asterix.common.api.IRequestReference;
import org.apache.asterix.common.context.IStorageComponentProvider;
import org.apache.asterix.common.dataflow.ICcApplicationContext;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.RuntimeDataException;
import org.apache.asterix.compiler.provider.ILangCompilationProvider;
import org.apache.asterix.hyracks.bootstrap.ApplicationConfigurator;
import org.apache.asterix.lang.common.base.IParser;
import org.apache.asterix.lang.common.base.IParserFactory;
import org.apache.asterix.lang.common.base.Statement;
import org.apache.asterix.lang.common.expression.VariableExpr;
import org.apache.asterix.lang.common.statement.Query;
import org.apache.asterix.metadata.MetadataManager;
import org.apache.asterix.om.base.IAObject;
import org.apache.asterix.translator.ExecutionPlans;
import org.apache.asterix.translator.IRequestParameters;
import org.apache.asterix.translator.IStatementExecutor;
import org.apache.asterix.translator.IStatementExecutor.ResultDelivery;
import org.apache.asterix.translator.IStatementExecutor.Stats;
import org.apache.asterix.translator.IStatementExecutorFactory;
import org.apache.asterix.translator.ResultProperties;
import org.apache.asterix.translator.SessionConfig;
import org.apache.asterix.translator.SessionOutput;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.api.application.IServiceContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.Warning;
import org.apache.hyracks.api.result.IResultSet;
import org.apache.hyracks.control.common.controllers.CCConfig;
import org.apache.hyracks.http.api.IServletRequest;
import org.apache.hyracks.http.api.IServletResponse;
import org.apache.hyracks.http.server.utils.HttpUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import io.netty.handler.codec.http.HttpResponseStatus;

public class QueryServiceServlet extends AbstractQueryApiServlet {
    protected static final Logger LOGGER = LogManager.getLogger();
    protected final ILangExtension.Language queryLanguage;
    private final ILangCompilationProvider compilationProvider;
    private final IStatementExecutorFactory statementExecutorFactory;
    private final IStorageComponentProvider componentProvider;
    private final IReceptionist receptionist;
    protected final IServiceContext serviceCtx;
    protected final Function<IServletRequest, Map<String, String>> optionalParamProvider;
    protected String hostName;

    public QueryServiceServlet(ConcurrentMap<String, Object> ctx, String[] paths, IApplicationContext appCtx,
            ILangExtension.Language queryLanguage, ILangCompilationProvider compilationProvider,
            IStatementExecutorFactory statementExecutorFactory, IStorageComponentProvider componentProvider,
            Function<IServletRequest, Map<String, String>> optionalParamProvider) {
        super(appCtx, ctx, paths);
        this.queryLanguage = queryLanguage;
        this.compilationProvider = compilationProvider;
        this.statementExecutorFactory = statementExecutorFactory;
        this.componentProvider = componentProvider;
        receptionist = appCtx.getReceptionist();
        this.serviceCtx = (IServiceContext) ctx.get(ServletConstants.SERVICE_CONTEXT_ATTR);
        this.optionalParamProvider = optionalParamProvider;
        try {
            this.hostName =
                    InetAddress.getByName(serviceCtx.getAppConfig().getString(CCConfig.Option.CLUSTER_PUBLIC_ADDRESS))
                            .getHostName();
        } catch (UnknownHostException e) {
            LOGGER.warn("Reverse DNS not properly configured, CORS defaulting to localhost", e);
            this.hostName = "localhost";
        }
    }

    @Override
    protected final void get(IServletRequest request, IServletResponse response) throws IOException {
        handleRequest(request, response, true);
    }

    @Override
    protected final void post(IServletRequest request, IServletResponse response) throws IOException {
        handleRequest(request, response, false);
    }

    @Override
    protected void options(IServletRequest request, IServletResponse response) throws Exception {
        if (request.getHeader("Origin") != null) {
            response.setHeader("Access-Control-Allow-Origin", request.getHeader("Origin"));
        }
        response.setHeader("Access-Control-Allow-Headers", "Origin, X-Requested-With, Content-Type, Accept");
        String server = getServerHeaderValue();
        if (server != null) {
            HttpUtil.setServerHeader(response, server);
        }
        response.setStatus(HttpResponseStatus.OK);
    }

    private static SessionOutput createSessionOutput(PrintWriter resultWriter) {
        SessionOutput.ResultDecorator resultPrefix = ResultUtil.createPreResultDecorator();
        SessionOutput.ResultDecorator resultPostfix = ResultUtil.createPostResultDecorator();
        SessionOutput.ResultAppender appendStatus = ResultUtil.createResultStatusAppender();
        SessionConfig sessionConfig = new SessionConfig(SessionConfig.OutputFormat.CLEAN_JSON);
        return new SessionOutput(sessionConfig, resultWriter, resultPrefix, resultPostfix, null, appendStatus);
    }

    protected void setRequestParam(IServletRequest request, QueryServiceRequestParameters param,
            Function<IServletRequest, Map<String, String>> optionalParamProvider, RequestExecutionState executionState)
            throws IOException, AlgebricksException {
        Map<String, String> optionalParams = null;
        if (optionalParamProvider != null) {
            optionalParams = optionalParamProvider.apply(request);
        }
        param.setParameters(this, request, optionalParams);
    }

    private void setAccessControlHeaders(IServletRequest request, IServletResponse response) throws IOException {
        //CORS
        if (request.getHeader("Origin") != null) {
            response.setHeader("Access-Control-Allow-Origin", request.getHeader("Origin"));
        }
        response.setHeader("Access-Control-Allow-Headers", "Origin, X-Requested-With, Content-Type, Accept");
    }

    private static String handlePath(ResultDelivery delivery) {
        switch (delivery) {
            case ASYNC:
                return "/status/";
            case DEFERRED:
                return "/result/";
            case IMMEDIATE:
            default:
                return "";
        }
    }

    /**
     * Determines the URI for a result handle based on the result
     * delivery mode. Usually there will be a "status" endpoint for ASYNC requests that exposes the status of the
     * execution and a "result" endpoint for DEFERRED requests that will deliver the result for a successful execution.
     *
     * @param path
     *            servlet path for this request
     * @param delivery
     *            ResultDelivery mode for this request
     * @return a handle (URL) that allows a client to access further information for this request
     */
    protected String getHandleUrl(String path, ResultDelivery delivery) {
        return path + handlePath(delivery);
    }

    protected String getHandleUrl(String host, String path, ResultDelivery delivery) {
        return "http://" + host + path + handlePath(delivery);
    }

    private void handleRequest(IServletRequest request, IServletResponse response, boolean forceReadOnly)
            throws IOException {
        final IRequestReference requestRef = receptionist.welcome(request);
        long elapsedStart = System.nanoTime();
        long errorCount = 1;
        Stats stats = new Stats();
        List<Warning> warnings = new ArrayList<>();
        Charset resultCharset = HttpUtil.setContentType(response, HttpUtil.ContentType.APPLICATION_JSON, request);
        PrintWriter httpWriter = response.writer();
        SessionOutput sessionOutput = createSessionOutput(httpWriter);
        ResponsePrinter responsePrinter = new ResponsePrinter(sessionOutput);
        ResultDelivery delivery = ResultDelivery.IMMEDIATE;
        QueryServiceRequestParameters param = newQueryRequestParameters();
        param.setRequestId(requestRef.getUuid());
        RequestExecutionState executionState = newRequestExecutionState();
        executionState.setRequestQueueTimeNanos(HttpUtil.getQueueWaitNanos(request));
        try {
            // buffer the output until we are ready to set the status of the response message correctly
            responsePrinter.begin();
            setRequestParam(request, param, optionalParamProvider, executionState);
            if (forceReadOnly) {
                param.setReadOnly(true);
            }
            String statement = param.getStatement();
            statement = statement == null || (!statement.isEmpty() && statement.charAt(statement.length() - 1) == ';')
                    ? statement : (statement + ";");
            if (statement != null && (statement.startsWith("UPSERT") || statement.startsWith("INSERT"))
                    && LOGGER.isDebugEnabled()) {
                LOGGER.debug("handleRequest: uuid={}, clientContextID={}, {}", requestRef.getUuid(),
                        param.getClientContextID(), param.toString());
            } else if (LOGGER.isInfoEnabled()) {
                LOGGER.info("handleRequest: uuid={}, clientContextID={}, {}", requestRef.getUuid(),
                        param.getClientContextID(), param.toString());
            }
            delivery = param.getMode();
            setSessionConfig(sessionOutput, param, delivery);
            final ResultProperties resultProperties =
                    new ResultProperties(delivery, param.getMaxResultReads(), param.getResultTtlInMillis());
            buildResponseHeaders(requestRef, sessionOutput, param, responsePrinter, delivery);
            responsePrinter.printHeaders();
            validateStatement(statement);
            if (param.isParseOnly()) {
                ResultUtil.ParseOnlyResult parseOnlyResult = parseStatement(statement);
                setAccessControlHeaders(request, response);
                executionState.setStatus(ResultStatus.SUCCESS, HttpResponseStatus.OK);
                response.setStatus(executionState.getHttpStatus());
                responsePrinter.addResultPrinter(new ParseOnlyResultPrinter(parseOnlyResult));
            } else {
                Map<String, byte[]> statementParams = org.apache.asterix.app.translator.RequestParameters
                        .serializeParameterValues(param.getStatementParams(), sessionOutput.config().fmt());
                setAccessControlHeaders(request, response);
                stats.setProfileType(param.getProfileType());
                IStatementExecutor.StatementProperties statementProperties =
                        new IStatementExecutor.StatementProperties();
                response.setStatus(HttpResponseStatus.OK);
                executeStatement(request, requestRef, statement, sessionOutput, resultProperties, statementProperties,
                        stats, param, executionState, param.getOptionalParams(), statementParams, responsePrinter,
                        warnings);
                if (delivery == ResultDelivery.ASYNC && !isOldApi(request)) {
                    executionState.setStatus(ResultStatus.SUCCESS, HttpResponseStatus.ACCEPTED);
                } else {
                    // the statements before the failed one are not rolled back, so the request has still taken effect
                    executionState.setStatus(executionState.failedStatementCount() > 0 ? ResultStatus.PARTIAL_SUCCESS
                            : ResultStatus.SUCCESS, HttpResponseStatus.OK);
                }
                response.setStatus(executionState.getHttpStatus());
            }
            errorCount = 0;
        } catch (Exception | org.apache.asterix.lang.sqlpp.parser.TokenMgrError e) {
            handleExecuteStatementException(e, executionState, param, response);
            response.setStatus(executionState.getHttpStatus());
            requestFailed(e, responsePrinter, executionState);
        } finally {
            executionState.finish();
        }
        Exception printFailure = printResultsQuietly(responsePrinter, requestRef);
        if (printFailure != null) {
            // the failure is reported in the response rather than thrown: part of it has already been sent
            executionState.setStatus(ResultStatus.FATAL, executionState.getHttpStatus());
            // a response that reports an error counts it, whether the request failed or the printing of it did
            errorCount = Math.max(errorCount, 1);
            requestFailed(printFailure, responsePrinter, executionState);
            printResultsQuietly(responsePrinter, requestRef);
        }
        try {
            // a request reporting its statements one by one counts the failure of one of them
            buildResponseFooters(elapsedStart, errorCount + executionState.failedStatementCount(), stats,
                    executionState, resultCharset, responsePrinter, delivery);
            responsePrinter.printFooters();
        } catch (Exception e) {
            LOGGER.warn("failure while printing the footers of {}", requestRef.getUuid(), e);
        } finally {
            // whatever failed, the response the client has already been sent part of must be terminated
            responsePrinter.end();
        }
        if (sessionOutput.out().checkError()) {
            // the writer keeps this to itself, so this is the only sign that the response did not all reach the
            // client; name what it is, since it reads as a fault here and is almost always one at the other end
            LOGGER.warn("the response of {} was not written in full; the client has most likely disconnected or"
                    + " stopped reading it", requestRef.getUuid());
        }
    }

    /**
     * Prints what the response has queued, answering with the failure instead of throwing it. Part of the response has
     * already been sent by the time this is reached, so what is left to do with a failure is to report it in the rest.
     *
     * @return what failed, or null where nothing did
     */
    private Exception printResultsQuietly(ResponsePrinter responsePrinter, IRequestReference requestRef) {
        try {
            responsePrinter.printResults();
            return null;
        } catch (Exception e) {
            LOGGER.warn("failure while printing the results of {}", requestRef.getUuid(), e);
            return e;
        }
    }

    protected RequestExecutionState newRequestExecutionState() throws HyracksDataException {
        return new RequestExecutionState();
    }

    protected void buildResponseHeaders(IRequestReference requestRef, SessionOutput sessionOutput,
            QueryServiceRequestParameters param, ResponsePrinter responsePrinter, ResultDelivery delivery) {
        responsePrinter.addHeaderPrinter(new RequestIdPrinter(requestRef.getUuid()));
        if (param.getClientContextID() != null && !param.getClientContextID().isEmpty()) {
            responsePrinter.addHeaderPrinter(new ClientContextIdPrinter(param.getClientContextID()));
        }
        if (sessionOutput.config().fmt() == SessionConfig.OutputFormat.ADM
                || sessionOutput.config().fmt() == SessionConfig.OutputFormat.CSV) {
            responsePrinter.addHeaderPrinter(new TypePrinter(sessionOutput.config()));
        }
    }

    protected void buildResponseResults(ResponsePrinter responsePrinter, SessionOutput sessionOutput,
            ExecutionPlans plans, List<Warning> warnings, RequestExecutionState executionState)
            throws HyracksDataException {
        responsePrinter.addResultPrinter(new PlansPrinter(plans, sessionOutput.config().getPlanFormat()));
        if (!warnings.isEmpty()) {
            List<ICodedMessage> codedWarnings = new ArrayList<>();
            warnings.forEach(warn -> codedWarnings.add(ExecutionWarning.of(warn)));
            responsePrinter.addResultPrinter(new WarningsPrinter(codedWarnings));
        }
    }

    protected ResponseMetrics buildResponseFooters(long elapsedStart, long errorCount, Stats stats,
            RequestExecutionState executionState, Charset resultCharset, ResponsePrinter responsePrinter,
            ResultDelivery delivery) {
        final ResponseMetrics metrics = ResponseMetrics.of(System.nanoTime() - elapsedStart, executionState.duration(),
                stats.getCount(), stats.getSize(), stats.getProcessedObjects(), errorCount,
                stats.getTotalWarningsCount(), stats.getCompileTimeNanos(), stats.getQueueWaitTimeNanos(),
                stats.getBufferCacheHitRatio(), stats.getBufferCachePageReadCount(), stats.getCloudReadRequestsCount(),
                stats.getCloudPagesReadCount(), stats.getCloudPagesPersistedCount());
        metrics.setMutationCount(stats.getMutationCount());
        metrics.setLockWaitTimeNanos(stats.getLockWaitTimeNanos());
        metrics.setRequestQueueTimeNanos(executionState.getRequestQueueTimeNanos());
        metrics.setListing(stats.getListedFiles(), stats.getFilteredFiles());
        metrics.setSpill(stats.getSpillBytesWritten(), stats.getSpillBytesRead());
        responsePrinter.addFooterPrinter(new CachedPlanPrinter(stats.isCachedPlan()));
        if (ResultDelivery.ASYNC != delivery) {
            responsePrinter.addFooterPrinter(new StatusPrinter(executionState.getResultStatus()));
            if (!executionState.getResponseFields().isEmpty() && !executionState.isResponseFieldsPrintedWithResult()) {
                responsePrinter.addFooterPrinter(new JsonFieldsPrinter(executionState.getResponseFields()));
            }
            responsePrinter.addFooterPrinter(new MetricsPrinter(metrics, resultCharset, requestMetrics(executionState),
                    executionState.getResponseMetrics()));
        } else {
            // in case of ASYNC mode and compilation/parsing error, we need to print the status
            responsePrinter.addFooterPrinter(new StatusPrinter(getAsyncResultStatus(executionState.getResultStatus())));
            // Only print selected metrics for async requests
            responsePrinter.addFooterPrinter(new MetricsPrinter(metrics, resultCharset,
                    Set.of(MetricsPrinter.Metrics.ELAPSED_TIME, MetricsPrinter.Metrics.QUEUE_WAIT_TIME,
                            MetricsPrinter.Metrics.REQUEST_QUEUE_TIME, MetricsPrinter.Metrics.COMPILE_TIME,
                            MetricsPrinter.Metrics.LOCK_WAIT_TIME, MetricsPrinter.Metrics.WARNING_COUNT,
                            MetricsPrinter.Metrics.ERROR_COUNT)));
        }

        if (isPrintingProfile(stats)) {
            responsePrinter.addFooterPrinter(new ProfilePrinter(stats.getJobProfile()));
        }
        return metrics;
    }

    private static ResultStatus getAsyncResultStatus(ResultStatus resultStatus) {
        return switch (resultStatus) {
            case FATAL -> ResultStatus.FATAL;
            case TIMEOUT -> ResultStatus.TIMEOUT;
            case FAILED -> ResultStatus.FAILED;
            default -> ResultStatus.QUEUED;
        };
    }

    protected void validateStatement(String statement) throws RuntimeDataException {
        if (statement == null || statement.isEmpty()) {
            throw new RuntimeDataException(NO_STATEMENT_PROVIDED);
        }
    }

    protected ResultUtil.ParseOnlyResult parseStatement(String statementsText) throws CompilationException {
        IParserFactory factory = compilationProvider.getParserFactory();
        IParser parser = factory.createParser(statementsText);
        List<Statement> stmts = parser.parse();
        QueryTranslator.validateStatements(stmts, true, RequestParameters.NO_CATEGORY_RESTRICTION_MASK);

        Set<VariableExpr> allExtVars = new HashSet<>();
        for (Statement stmt : stmts) {
            Query query = (Query) stmt;
            Set<VariableExpr> stmtExtVars = compilationProvider.getRewriterFactory().createQueryRewriter()
                    .getExternalVariables(query.getBody());
            allExtVars.addAll(stmtExtVars);
        }
        return new ResultUtil.ParseOnlyResult(allExtVars);
    }

    protected void executeStatement(IServletRequest request, IRequestReference requestReference, String statementsText,
            SessionOutput sessionOutput, ResultProperties resultProperties,
            IStatementExecutor.StatementProperties statementProperties, Stats stats,
            QueryServiceRequestParameters param, RequestExecutionState executionState,
            Map<String, String> optionalParameters, Map<String, byte[]> statementParameters,
            ResponsePrinter responsePrinter, List<Warning> warnings) throws Exception {
        IClusterManagementWork.ClusterState clusterState =
                ((ICcApplicationContext) appCtx).getClusterStateManager().getState();
        if (clusterState != IClusterManagementWork.ClusterState.ACTIVE) {
            // using a plain IllegalStateException here to get into the right catch clause for a 500
            throw new IllegalStateException("Cannot execute request, cluster is " + clusterState);
        }
        IParser parser = compilationProvider.getParserFactory().createParser(statementsText);
        List<Statement> statements = parser.parse();
        long maxWarnings = sessionOutput.config().getMaxWarnings();
        parser.getWarnings(warnings, maxWarnings);
        long parserTotalWarningsCount = parser.getTotalWarningsCount();
        MetadataManager.INSTANCE.init();
        IStatementExecutor translator = statementExecutorFactory.create((ICcApplicationContext) appCtx, statements,
                sessionOutput, compilationProvider, componentProvider, responsePrinter);
        executionState.start();
        Map<String, IAObject> stmtParams =
                org.apache.asterix.app.translator.RequestParameters.deserializeParameterValues(statementParameters);
        int stmtCategoryRestriction = org.apache.asterix.app.translator.RequestParameters
                .getStatementCategoryRestrictionMask(param.isReadOnly());
        IRequestParameters requestParameters =
                newRequestParameters(param, requestReference, statementsText, getResultSet(), resultProperties, stats,
                        statementProperties, optionalParameters, stmtParams, stmtCategoryRestriction);
        translator.compileAndExecute(getHyracksClientConnection(), requestParameters);
        executionState.end();
        translator.getWarnings(warnings, maxWarnings - warnings.size());
        stats.updateTotalWarningsCount(parserTotalWarningsCount);
        buildResponseResults(responsePrinter, sessionOutput, translator.getExecutionPlans(), warnings, executionState);
    }

    private void setSessionConfig(SessionOutput sessionOutput, QueryServiceRequestParameters param,
            ResultDelivery delivery) {
        String handleUrl = param.isIncludeHost() ? getHandleUrl(param.getHost(), param.getPath(), delivery)
                : getHandleUrl(param.getPath(), delivery);
        sessionOutput.setHandleAppender(ResultUtil.createResultHandleAppender(handleUrl));
        SessionConfig sessionConfig = sessionOutput.config();
        SessionConfig.ClientType clientType = param.getClientType();
        SessionConfig.OutputFormat format = param.getFormat();
        SessionConfig.PlanFormat planFormat = param.getPlanFormat();
        SessionConfig.HyracksJobFormat hyracksJobFormat = param.getHyracksJobFormat();
        sessionConfig.setClientType(clientType);
        sessionConfig.setFmt(format);
        sessionConfig.setPlanFormat(planFormat);
        sessionConfig.setHyracksJobFormat(hyracksJobFormat);
        sessionConfig.setMaxWarnings(param.getMaxWarnings());
        sessionConfig.setExecuteQuery(!param.isCompileOnly());
        sessionConfig.set(SessionConfig.FORMAT_WRAPPER_ARRAY, true);
        sessionConfig.set(SessionConfig.OOB_EXPR_TREE, param.isExpressionTree());
        sessionConfig.set(SessionConfig.OOB_REWRITTEN_EXPR_TREE, param.isRewrittenExpressionTree());
        sessionConfig.set(SessionConfig.OOB_LOGICAL_PLAN, param.isLogicalPlan());
        sessionConfig.set(SessionConfig.OOB_OPTIMIZED_LOGICAL_PLAN, param.isOptimizedLogicalPlan());
        sessionConfig.set(SessionConfig.OOB_HYRACKS_JOB, param.isJob());
        sessionConfig.set(SessionConfig.FORMAT_INDENT_JSON, param.isPretty());
        sessionConfig.set(SessionConfig.FORMAT_QUOTE_RECORD,
                format != SessionConfig.OutputFormat.CLEAN_JSON && format != SessionConfig.OutputFormat.LOSSLESS_JSON
                        && format != SessionConfig.OutputFormat.LOSSLESS_ADM_JSON);
        sessionConfig.set(SessionConfig.FORMAT_CSV_HEADER, param.isCSVWithHeader());
        sessionConfig.setTimeout(param.getTimeout());
        sessionConfig.setIncludeHost(param.isIncludeHost());
    }

    protected QueryServiceRequestParameters newQueryRequestParameters() {
        return new QueryServiceRequestParameters();
    }

    protected IRequestParameters newRequestParameters(QueryServiceRequestParameters param,
            IRequestReference requestReference, String statementsText, IResultSet resultSet,
            ResultProperties resultProperties, Stats stats, IStatementExecutor.StatementProperties statementProperties,
            Map<String, String> optionalParameters, Map<String, IAObject> stmtParams, int stmtCategoryRestriction) {
        RequestParameters requestParameters = new RequestParameters(requestReference, statementsText, resultSet,
                resultProperties, stats, statementProperties, null, param.getClientContextID(), param.getDataverse(),
                optionalParameters, stmtParams, param.isMultiStatement(), stmtCategoryRestriction);
        requestParameters.setPrintSignature(param.isSignature());
        requestParameters.setSQLCompatMode(param.isSQLCompatMode());
        requestParameters.setSkipQueryPlanCache(param.isSkipQueryPlanCache());
        return requestParameters;
    }

    /** The metrics a request reports for itself. Overridable for a response that reports some of them elsewhere. */
    protected Set<MetricsPrinter.Metrics> requestMetrics(RequestExecutionState executionState) {
        return EnumSet.allOf(MetricsPrinter.Metrics.class);
    }

    protected static boolean isPrintingProfile(IStatementExecutor.Stats stats) {
        return stats.getProfileType() == Stats.ProfileType.FULL && stats.getJobProfile() != null;
    }

    protected final String getServerHeaderValue() {
        String name = getApplicationName();
        if (name == null) {
            return null;
        }
        String version = getApplicationVersion();
        return version != null ? name + "/" + version : name;
    }

    protected String getApplicationName() {
        return ApplicationConfigurator.APPLICATION_NAME;
    }

    protected String getApplicationVersion() {
        return ApplicationConfigurator.getApplicationVersion(appCtx.getBuildProperties());
    }

    protected boolean isOldApi(IServletRequest request) {
        return true;
    }
}
