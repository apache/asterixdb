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
package org.apache.asterix.external.input.record.reader.aws;

import static org.apache.hyracks.util.LogRedactionUtil.userData;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.function.IntToLongFunction;

import org.apache.asterix.external.util.aws.s3.S3Utils;
import org.apache.hyracks.api.util.ExceptionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * The body of one S3 object, read through a single GET, that survives the connection being closed part way through
 * the body. When a read fails (or the body ends before its Content-Length), the object is opened again with a ranged
 * GET starting at the first byte not yet returned to the caller, pinned to the ETag of the first response so a
 * replaced object is never stitched together from two versions. Up to {@link #MAX_RESUMES_WITHOUT_PROGRESS} resumes
 * in a row that deliver no new byte are attempted before the original failure is thrown.
 */
public class ResumableS3InputStream extends InputStream {

    static final int MAX_RESUMES_WITHOUT_PROGRESS = 5;
    private static final long MAX_BACKOFF_MILLIS = 8_000;
    private static final IntToLongFunction DEFAULT_BACKOFF =
            attempt -> Math.min(1_000L << Math.min(attempt - 1, 3), MAX_BACKOFF_MILLIS);
    private static final Logger LOGGER = LogManager.getLogger();

    private final S3Client s3Client;
    private final GetObjectRequest request;
    private final String eTag;
    private final long contentLength;
    private final IntToLongFunction backoffMillis;
    private final byte[] single = new byte[1];
    private volatile ResponseInputStream<GetObjectResponse> current;
    private long position;
    private int resumesWithoutProgress;
    private volatile boolean closed;

    public ResumableS3InputStream(S3Client s3Client, GetObjectRequest request,
            ResponseInputStream<GetObjectResponse> firstResponse) {
        this(s3Client, request, firstResponse, DEFAULT_BACKOFF);
    }

    ResumableS3InputStream(S3Client s3Client, GetObjectRequest request,
            ResponseInputStream<GetObjectResponse> firstResponse, IntToLongFunction backoffMillis) {
        if (request.range() != null) {
            throw new IllegalArgumentException("resuming a ranged GET is not supported");
        }
        this.s3Client = s3Client;
        this.request = request;
        this.current = firstResponse;
        this.eTag = firstResponse.response().eTag();
        Long length = firstResponse.response().contentLength();
        this.contentLength = length == null ? -1 : length;
        this.backoffMillis = backoffMillis;
    }

    @Override
    public int read() throws IOException {
        int n = read(single, 0, 1);
        return n < 0 ? -1 : single[0] & 0xFF;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (len == 0) {
            return 0;
        }
        while (true) {
            IOException failure;
            try {
                int n = current.read(b, off, len);
                if (n > 0) {
                    position += n;
                    resumesWithoutProgress = 0;
                    return n;
                }
                if (n == 0) {
                    return 0;
                }
                if (contentLength < 0 || position >= contentLength) {
                    return -1;
                }
                failure = new EOFException("Premature end of S3 object body (expected: " + contentLength
                        + "; received: " + position + ")");
            } catch (IOException e) {
                failure = e;
            }
            resume(failure);
        }
    }

    @Override
    public int available() {
        try {
            return current.available();
        } catch (IOException e) {
            // current may be a stream that a failed read just aborted
            return 0;
        }
    }

    /**
     * Abandons the current connection without draining it, and stops any further resume.
     */
    public void abort() {
        closed = true;
        current.abort();
    }

    @Override
    public void close() throws IOException {
        closed = true;
        current.close();
    }

    private void resume(IOException failure) throws IOException {
        while (true) {
            if (closed || Thread.currentThread().isInterrupted() || ExceptionUtils.causedByInterrupt(failure, true)
                    || resumesWithoutProgress >= MAX_RESUMES_WITHOUT_PROGRESS) {
                throw failure;
            }
            resumesWithoutProgress++;
            LOGGER.warn("Reading S3 object {} failed at byte {} of {}; resuming ({}/{})", userData(request.key()),
                    position, contentLength, resumesWithoutProgress, MAX_RESUMES_WITHOUT_PROGRESS, failure);
            abortQuietly(current);
            try {
                Thread.sleep(backoffMillis.applyAsLong(resumesWithoutProgress));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                failure.addSuppressed(e);
                throw failure;
            }
            try {
                current = openFrom(position);
            } catch (S3Exception e) {
                failure.addSuppressed(e);
                // a 412 means the object was replaced since the first GET (If-Match failed): never mix two versions.
                // Errors that another attempt cannot fix (deleted object, expired credentials, ...) fail fast too.
                if (!isRetryable(e)) {
                    throw failure;
                }
                continue;
            } catch (SdkException | IOException e) {
                failure.addSuppressed(e);
                if (ExceptionUtils.causedByInterrupt(e, true)) {
                    throw failure;
                }
                continue;
            }
            if (closed) {
                abortQuietly(current);
                throw failure;
            }
            return;
        }
    }

    private static boolean isRetryable(S3Exception e) {
        if (e.statusCode() >= 500) {
            return true;
        }
        AwsErrorDetails details = e.awsErrorDetails();
        return details != null && details.errorCode() != null && S3Utils.isRetryableError(details.errorCode());
    }

    private ResponseInputStream<GetObjectResponse> openFrom(long offset) throws IOException {
        GetObjectRequest.Builder builder = request.toBuilder().range("bytes=" + offset + "-");
        if (eTag != null) {
            builder.ifMatch(eTag);
        }
        ResponseInputStream<GetObjectResponse> resumed = s3Client.getObject(builder.build());
        String contentRange = resumed.response().contentRange();
        try {
            if (contentRange == null) {
                // the server ignored the Range header and sent the whole object: skip what was already returned
                resumed.skipNBytes(offset);
            } else if (!contentRange.startsWith("bytes " + offset + "-")) {
                throw new IOException("Unexpected Content-Range '" + contentRange + "' resuming at byte " + offset);
            }
        } catch (IOException e) {
            abortQuietly(resumed);
            throw e;
        }
        return resumed;
    }

    private static void abortQuietly(ResponseInputStream<?> stream) {
        try {
            stream.abort();
        } catch (Exception e) {
            LOGGER.debug("Failed to abort S3 object stream", e);
        }
    }
}
