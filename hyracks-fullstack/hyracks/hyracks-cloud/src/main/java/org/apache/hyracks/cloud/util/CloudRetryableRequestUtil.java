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
package org.apache.hyracks.cloud.util;

import static org.apache.hyracks.cloud.io.request.ICloudRequest.asReturnableRequest;

import java.io.IOException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.util.ExceptionUtils;
import org.apache.hyracks.cloud.io.request.ICloudBeforeRetryRequest;
import org.apache.hyracks.cloud.io.request.ICloudRequest;
import org.apache.hyracks.cloud.io.request.ICloudRetryPredicate;
import org.apache.hyracks.cloud.io.request.ICloudReturnableRequest;
import org.apache.hyracks.util.ExponentialRetryPolicy;
import org.apache.hyracks.util.IRetryPolicy;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.azure.core.exception.AzureException;
import com.azure.core.exception.HttpResponseException;
import com.google.cloud.BaseServiceException;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.exception.SdkServiceException;

/**
 * Run {@link ICloudRequest} and {@link ICloudReturnableRequest} with retries.
 * <p>
 * Every cloud storage request gets the same budget: one attempt plus {@link #NUMBER_OF_RETRIES} retries, unless it
 * fails with a {@link #isClientError client error}, which is not retried at all. The retry belongs where the single
 * request is made, so that it repeats exactly that request and nothing that already succeeded around it. A caller
 * wrapping an operation that makes such requests must not retry it again: that multiplies the attempts, and an
 * operation that has done part of its work is not safe to repeat.
 */
public class CloudRetryableRequestUtil {
    /**
     * Whether simulating/testing unstable cloud environment or not. This value affects the number of retries.
     * Set this as a system property to 'true' to indicate running an unstable cloud environment.
     *
     * @see System#setProperty(String, String)
     */
    public static final String CLOUD_UNSTABLE_MODE = "cloud.unstable.mode";
    private static final int STABLE_NUMBER_OF_RETRIES = 10;
    private static final long STABLE_MAX_DELAY_BETWEEN_RETRIES_IN_MILLIS = 10_000;
    private static final int UNSTABLE_NUMBER_OF_RETRIES = 100;
    private static final int UNSTABLE_MAX_DELAY_BETWEEN_RETRIES_IN_MILLIS = 0;
    private static final Logger LOGGER = LogManager.getLogger();
    public static final int NUMBER_OF_RETRIES = getNumberOfRetries();
    public static final long MAX_DELAY_BETWEEN_RETRIES = getMaxDelayBetweenRetries();

    // the codes besides throttling and clock skew that the SDK retries, from its internal AwsErrorCode
    private static final Set<String> TRANSIENT_AWS_ERROR_CODES = Set.of("RequestTimeout", "RequestTimeoutException",
            "ExpiredToken", "ExpiredTokenException", "PriorRequestNotComplete");
    private static final ICloudRetryPredicate RETRY_ALWAYS_PREDICATE = e -> true;
    private static final ICloudBeforeRetryRequest NO_OP_BEFORE_RETRY = () -> {
    };

    private CloudRetryableRequestUtil() {
    }

    /**
     * Run an idempotent request and will retry if failed or interrupted
     *
     * @param request request to run
     */
    public static void run(ICloudRequest request) throws HyracksDataException {
        run(request, NO_OP_BEFORE_RETRY);
    }

    /**
     * Run a none-idempotent request and will retry if failed or interrupted.
     * As the operation is not idempotent, {@link ICloudBeforeRetryRequest} ensures the idempotency of the provided operation
     *
     * @param request request to run
     * @param retry   a pre-retry routine to make the operation idempotent
     */
    public static void run(ICloudRequest request, ICloudBeforeRetryRequest retry) throws HyracksDataException {
        run(asReturnableRequest(request), retry);
    }

    /**
     * Run an idempotent returnable request and will retry if failed or interrupted.
     *
     * @param request request to run
     * @param <T>     return type
     * @return a value of return type
     */
    public static <T> T run(ICloudReturnableRequest<T> request) throws HyracksDataException {
        return run(request, NO_OP_BEFORE_RETRY);
    }

    /**
     * Run a none-idempotent returnable request and will retry if failed or interrupted.
     * As the operation is not idempotent, {@link ICloudBeforeRetryRequest} ensures the idempotency of the provided operation
     *
     * @param request request to run
     * @param <T>     return type
     * @param retry   a pre-retry routine to make the operation idempotent
     * @return a value of return type
     */
    public static <T> T run(ICloudReturnableRequest<T> request, ICloudBeforeRetryRequest retry)
            throws HyracksDataException {
        boolean interrupted = Thread.interrupted();
        try {
            while (true) {
                try {
                    return doRun(request, retry, RETRY_ALWAYS_PREDICATE);
                } catch (Throwable e) {
                    // clear & check any interrupted status
                    boolean currentCycleInterrupted = Thread.interrupted();
                    interrupted |= currentCycleInterrupted;
                    if (ExceptionUtils.causedByThreadInterrupt(e) || currentCycleInterrupted) {
                        interrupted = true;
                        LOGGER.debug(
                                "Suppressing interrupt in run(). causedByInterrupt: {}, currentCycleInterrupted: {}",
                                ExceptionUtils.causedByThreadInterrupt(e), currentCycleInterrupted);
                    } else {
                        // The cause isn't an interruption, rethrow
                        throw e;
                    }
                    retry.beforeRetry();
                    LOGGER.warn("Ignored interrupting ICloudReturnableRequest", e);
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Run an idempotent request and will retry if failed.
     * This will not retry if the thread is interrupted
     *
     * @param request request to run
     */
    public static void runWithNoRetryOnInterruption(ICloudRequest request) throws HyracksDataException {
        runWithNoRetryOnInterruption(request, RETRY_ALWAYS_PREDICATE);
    }

    /**
     * Run a none-idempotent request and will retry if failed
     * This will not retry if the thread is interrupted.
     * As the operation is not idempotent, {@link ICloudBeforeRetryRequest} ensures the idempotency of the provided operation
     *
     * @param request request to run
     * @param retry   a pre-retry routine to make the operation idempotent
     */
    public static void runWithNoRetryOnInterruption(ICloudRequest request, ICloudBeforeRetryRequest retry)
            throws HyracksDataException {
        doRun(request, retry);
    }

    public static void runWithNoRetryOnInterruption(ICloudRequest request, ICloudRetryPredicate shouldRetry)
            throws HyracksDataException {
        doRun(request, NO_OP_BEFORE_RETRY, shouldRetry);
    }

    public static <T> T runWithNoRetryOnInterruption(ICloudReturnableRequest<T> request) throws HyracksDataException {
        return runWithNoRetryOnInterruption(request, NO_OP_BEFORE_RETRY, RETRY_ALWAYS_PREDICATE);
    }

    public static <T> T runWithNoRetryOnInterruption(ICloudReturnableRequest<T> request, ICloudBeforeRetryRequest retry)
            throws HyracksDataException {
        return runWithNoRetryOnInterruption(request, retry, RETRY_ALWAYS_PREDICATE);
    }

    public static <T> T runWithNoRetryOnInterruption(ICloudReturnableRequest<T> request,
            ICloudRetryPredicate shouldRetry) throws HyracksDataException {
        return runWithNoRetryOnInterruption(request, NO_OP_BEFORE_RETRY, shouldRetry);
    }

    public static <T> T runWithNoRetryOnInterruption(ICloudReturnableRequest<T> request, ICloudBeforeRetryRequest retry,
            ICloudRetryPredicate shouldRetry) throws HyracksDataException {
        return doRun(request, retry, shouldRetry);
    }

    private static <T> T doRun(ICloudReturnableRequest<T> request, ICloudBeforeRetryRequest retry,
            ICloudRetryPredicate shouldRetry) throws HyracksDataException {
        int attempt = 1;
        IRetryPolicy retryPolicy = null;
        while (true) {
            try {
                return request.call();
            } catch (IOException | BaseServiceException | SdkException | AzureException e) {
                if (isClientError(e) || !shouldRetry.test(e)) {
                    // the only record of this failure: it is not retried, so no later attempt will log it
                    LOGGER.warn("Not retrying ICloudReturnableRequest, the failure was deemed non-retryable", e);
                    throw HyracksDataException.create(e);
                }
                if (retryPolicy == null) {
                    retryPolicy = new ExponentialRetryPolicy(NUMBER_OF_RETRIES, MAX_DELAY_BETWEEN_RETRIES);
                }
                if (ExceptionUtils.causedByThreadInterrupt(e) && !Thread.currentThread().isInterrupted()) {
                    LOGGER.warn("Lost suppressed interrupt during ICloudReturnableRequest", e);
                    Thread.currentThread().interrupt();
                }
                try {
                    // read once, so the branch taken and the message logged cannot disagree
                    boolean interrupted = Thread.currentThread().isInterrupted();
                    if (interrupted || !retryPolicy.retry(e)) {
                        if (interrupted) {
                            LOGGER.debug("Exiting doRun() loop, thread was interrupted. attempt: {}/{}", attempt,
                                    NUMBER_OF_RETRIES);
                        } else {
                            // the last attempt is not logged by the retry path below, so without this the failure
                            // that actually aborted the operation would only surface as a thrown exception
                            LOGGER.error("Exhausted retries ({}) performing ICloudReturnableRequest", NUMBER_OF_RETRIES,
                                    e);
                        }
                        throw HyracksDataException.create(e);
                    }
                } catch (InterruptedException interruptedEx) {
                    LOGGER.debug("Thread interrupted while waiting for retry policy backoff.");
                    throw HyracksDataException.create(interruptedEx);
                }
                attempt++;
                retry.beforeRetry();
                LOGGER.warn("Failed to perform ICloudReturnableRequest, performing {}/{}", attempt, NUMBER_OF_RETRIES,
                        e);
            }
        }
    }

    private static void doRun(ICloudRequest request, ICloudBeforeRetryRequest retry) throws HyracksDataException {
        doRun(request, retry, RETRY_ALWAYS_PREDICATE);
    }

    private static void doRun(ICloudRequest request, ICloudBeforeRetryRequest retry, ICloudRetryPredicate shouldRetry)
            throws HyracksDataException {
        doRun(asReturnableRequest(request), retry, shouldRetry);
    }

    /**
     * Whether a failure is one this class's requests repeat: an {@link IOException}, or a cloud SDK failure (AWS, GCS
     * or Azure), anywhere in its cause chain. An {@link Error} is never one, nor is a failure with neither in its
     * chain, such as a programming error.
     *
     * @param failure the failure
     * @return true if the failure is worth repeating
     */
    public static boolean isRetryableFailure(Throwable failure) {
        if (failure instanceof Error) {
            return false;
        }
        // identity, not equals: a cause chain that loops back on itself must still end
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = failure; cause != null && seen.add(cause); cause = cause.getCause()) {
            if (cause instanceof IOException || cause instanceof SdkException || cause instanceof BaseServiceException
                    || cause instanceof AzureException) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a failure is a client error, anywhere in its cause chain: an AWS, GCS or Azure response with a 4xx
     * status other than 408 (request timeout) and 429 (too many requests). A missing object, a refused credential or
     * a bad request does not change by waiting, so such a failure is not worth repeating, even where
     * {@link #isRetryableFailure} accepts it. An AWS error that the SDK itself treats as transient is not a client
     * error whatever its status: throttling, clock skew, a request timeout, an expired token, or a prior request that
     * has not completed.
     *
     * @param failure the failure
     * @return true if the failure is such a client error
     */
    public static boolean isClientError(Throwable failure) {
        // identity, not equals: a cause chain that loops back on itself must still end
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = failure; cause != null && seen.add(cause); cause = cause.getCause()) {
            if (!isTransientAwsError(cause) && isClientErrorStatus(statusOf(cause))) {
                return true;
            }
        }
        return false;
    }

    private static int statusOf(Throwable failure) {
        if (failure instanceof SdkServiceException aws) {
            return aws.statusCode();
        }
        if (failure instanceof BaseServiceException gcs) {
            return gcs.getCode();
        }
        if (failure instanceof HttpResponseException azure && azure.getResponse() != null) {
            return azure.getResponse().getStatusCode();
        }
        return 0;
    }

    // AWS sends some transient errors with a 400 or 403 status: S3 answers RequestTimeout when an upload stalls, and
    // STS answers Throttling to a credential refresh that an unrelated request is waiting on
    private static boolean isTransientAwsError(Throwable failure) {
        if (!(failure instanceof SdkServiceException aws)) {
            return false;
        }
        if (aws.isThrottlingException() || aws.isClockSkewException()) {
            return true;
        }
        return aws instanceof AwsServiceException service && service.awsErrorDetails() != null
                && TRANSIENT_AWS_ERROR_CODES.contains(service.awsErrorDetails().errorCode());
    }

    private static boolean isClientErrorStatus(int statusCode) {
        return statusCode >= 400 && statusCode < 500 && statusCode != 408 && statusCode != 429;
    }

    private static int getNumberOfRetries() {
        boolean unstable = Boolean.getBoolean(CLOUD_UNSTABLE_MODE);
        return unstable ? UNSTABLE_NUMBER_OF_RETRIES : STABLE_NUMBER_OF_RETRIES;
    }

    private static long getMaxDelayBetweenRetries() {
        boolean unstable = Boolean.getBoolean(CLOUD_UNSTABLE_MODE);
        return unstable ? UNSTABLE_MAX_DELAY_BETWEEN_RETRIES_IN_MILLIS : STABLE_MAX_DELAY_BETWEEN_RETRIES_IN_MILLIS;
    }
}
