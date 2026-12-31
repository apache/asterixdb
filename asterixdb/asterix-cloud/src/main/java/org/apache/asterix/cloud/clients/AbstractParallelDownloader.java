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
package org.apache.asterix.cloud.clients;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.util.ExceptionUtils;
import org.apache.hyracks.cloud.util.CloudRetryableRequestUtil;
import org.apache.hyracks.util.ExponentialRetryPolicy;
import org.apache.hyracks.util.IRetryPolicy;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public abstract class AbstractParallelDownloader implements IParallelDownloader {
    private static final Logger LOGGER = LogManager.getLogger();
    // a bootstrap can fail hundreds of files at once; the error log lists them all, the exception only needs a sample
    private static final int MAX_SUPPRESSED_FAILURES = 10;

    /**
     * One attempt at downloading a batch of files. It downloads them through a {@link DownloadStaging}, so whatever way
     * it ends, each destination holds either a complete copy or what it held before.
     */
    @FunctionalInterface
    protected interface IFilesDownloadAttempt {
        /**
         * Downloads each file once, waiting for all of them, and reports the ones that failed rather than stopping
         * at the first failure, so that a retry can repeat exactly those.
         *
         * @param toDownload the files to download
         * @return the files that failed to download, each with its failure; empty when all of them succeeded
         * @throws IOException          if a local directory could not be prepared, before any download was started
         * @throws InterruptedException if interrupted while waiting for the downloads
         */
        Map<FileReference, Throwable> download(Collection<FileReference> toDownload)
                throws IOException, InterruptedException;
    }

    /**
     * Downloads the files, repeating only those that failed, with the budget and pace of
     * {@link CloudRetryableRequestUtil}. Every file is a single GET that replaces its destination, so it is safe to
     * repeat on its own, and repeating the whole batch would download again what already succeeded.
     *
     * @param toDownload  the files to download
     * @param attempt    one attempt at downloading a batch of files
     * @throws HyracksDataException naming a failed file, once the retries are exhausted, a failure is not worth
     *                              repeating, or the thread is interrupted
     */
    protected static void retryFailedFiles(Collection<FileReference> toDownload, IFilesDownloadAttempt attempt)
            throws HyracksDataException {
        retryFailedFiles(toDownload, attempt, new ExponentialRetryPolicy(CloudRetryableRequestUtil.NUMBER_OF_RETRIES,
                CloudRetryableRequestUtil.MAX_DELAY_BETWEEN_RETRIES));
    }

    /**
     * {@link #retryFailedFiles(Collection, IFilesDownloadAttempt)} with the given policy deciding whether, and after
     * what pause, to repeat the failed files.
     *
     * @param retryPolicy consulted once per attempt that leaves files failed
     */
    static void retryFailedFiles(Collection<FileReference> toDownload, IFilesDownloadAttempt attempt,
            IRetryPolicy retryPolicy) throws HyracksDataException {
        // an attempt keys its downloads by file, so a duplicate would be started twice and only one of them awaited
        Collection<FileReference> remaining = new LinkedHashSet<>(toDownload);
        int retries = 0;
        try {
            while (true) {
                Map<FileReference, Throwable> failed = attempt.download(remaining);
                if (failed.isEmpty()) {
                    return;
                }
                Map.Entry<FileReference, Throwable> first = failed.entrySet().iterator().next();
                if (Thread.currentThread().isInterrupted()) {
                    throw toException(first, failed);
                }
                for (Map.Entry<FileReference, Throwable> entry : failed.entrySet()) {
                    if (ExceptionUtils.causedByThreadInterrupt(entry.getValue()) || !isRetryable(entry.getValue())) {
                        throw toException(entry, failed);
                    }
                }
                int attempted = remaining.size();
                remaining = new ArrayList<>(failed.keySet());
                if (!retryPolicy.retry(first.getValue())) {
                    LOGGER.error("Exhausted retries ({}) - failed to download {} files: {}",
                            CloudRetryableRequestUtil.NUMBER_OF_RETRIES, failed.size(), failed.keySet(),
                            first.getValue());
                    throw toException(first, failed);
                }
                retries++;
                LOGGER.warn("Failed to download {} of {} files, retry {}/{}", failed.size(), attempted, retries,
                        CloudRetryableRequestUtil.NUMBER_OF_RETRIES, first.getValue());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw HyracksDataException.create(e);
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
    }

    /**
     * Downloads the files with a single attempt, and reports the files that failed the same way
     * {@link #retryFailedFiles} does when it gives up.
     *
     * @param toDownload   the files to download
     * @param attempt    one attempt at downloading a batch of files
     * @throws HyracksDataException naming a failed file, if any file failed
     */
    protected static void downloadOnce(Collection<FileReference> toDownload, IFilesDownloadAttempt attempt)
            throws HyracksDataException {
        Collection<FileReference> files = new LinkedHashSet<>(toDownload);
        try {
            Map<FileReference, Throwable> failed = attempt.download(files);
            if (!failed.isEmpty()) {
                throw toException(failed.entrySet().iterator().next(), failed);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw HyracksDataException.create(e);
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
    }

    /**
     * The exception reporting a failed download. It names the file and how many failed, takes the chosen file's
     * failure as its cause, and carries the other files' failures as suppressed exceptions, so that the cause of every
     * failed file reaches whoever handles it, not only one.
     */
    private static HyracksDataException toException(Map.Entry<FileReference, Throwable> chosen,
            Map<FileReference, Throwable> failed) {
        Throwable failure = chosen.getValue();
        HyracksDataException e = new HyracksDataException("Failed to download " + failed.size() + " file(s), including "
                + chosen.getKey().getRelativePath() + ": " + failure.getMessage(), failure);
        int attached = 0;
        for (Throwable other : failed.values()) {
            if (attached == MAX_SUPPRESSED_FAILURES) {
                break;
            }
            if (other != failure) {
                e.addSuppressed(other);
                attached++;
            }
        }
        return e;
    }

    /**
     * Whether a failure is worth repeating: one {@link CloudRetryableRequestUtil#isRetryableFailure} accepts, unless
     * it is a {@link CloudRetryableRequestUtil#isClientError client error}.
     */
    private static boolean isRetryable(Throwable failure) {
        return CloudRetryableRequestUtil.isRetryableFailure(failure)
                && !CloudRetryableRequestUtil.isClientError(failure);
    }

    public void downloadDirectoriesWithRetry(Collection<FileReference> toDownload) throws HyracksDataException {
        Set<FileReference> failedFiles = new HashSet<>(toDownload);
        // retries only the files that failed, each a download that is safe to repeat, with the shared budget
        IRetryPolicy retryPolicy = new ExponentialRetryPolicy(CloudRetryableRequestUtil.NUMBER_OF_RETRIES,
                CloudRetryableRequestUtil.MAX_DELAY_BETWEEN_RETRIES);
        int attempt = 1;
        while (true) {
            try {
                failedFiles = downloadDirectories(toDownload);

                if (failedFiles.isEmpty()) {
                    return;
                }

                if (!retryPolicy.retry(null)) {
                    LOGGER.error("Exhausted retries ({}) — failed to download {} directories: {}",
                            CloudRetryableRequestUtil.NUMBER_OF_RETRIES, failedFiles.size(), failedFiles);
                    throw HyracksDataException.create(ErrorCode.FAILED_IO_OPERATION);
                }

                LOGGER.warn("Failed to download directories (attempt {}/{}), retrying. Remaining: {}", attempt,
                        CloudRetryableRequestUtil.NUMBER_OF_RETRIES, failedFiles.size());
            } catch (IOException | ExecutionException | InterruptedException e) {
                if (ExceptionUtils.causedByInterrupt(e) && !Thread.currentThread().isInterrupted()) {
                    LOGGER.warn("Lost suppressed interrupt during downloadDirectory retry", e);
                    throw HyracksDataException.create(e);
                }
                try {
                    if (!retryPolicy.retry(e)) {
                        LOGGER.error("Exhausted retries ({}) — failed to download {} directories: {}",
                                CloudRetryableRequestUtil.NUMBER_OF_RETRIES, failedFiles.size(), failedFiles);
                        throw HyracksDataException.create(e);
                    }
                } catch (InterruptedException e1) {
                    throw HyracksDataException.create(e1);
                }
                LOGGER.warn("Failed to downloadDirectories, performing {}/{}", attempt,
                        CloudRetryableRequestUtil.NUMBER_OF_RETRIES, e);
            }
            attempt++;
        }
    }

    protected abstract Set<FileReference> downloadDirectories(Collection<FileReference> toDownload)
            throws ExecutionException, InterruptedException, IOException;

    /**
     * The configured object store prefix. Every object key is this prefix followed by the file's
     * device-relative path, since that is how {@code AbstractCloudIOManager#open} names what it writes.
     */
    protected abstract String getPrefix();

    /**
     * Maps an object key onto its local file, on the same IO device as the directory the download was
     * requested for. Only the configured prefix is stripped; the rest of the key is the device-relative
     * path verbatim. The device cannot be taken from the key: object storage is a flat, cluster-wide
     * namespace that deliberately does not record which local device a node keeps a file on.
     */
    protected final FileReference toLocalFile(FileReference directory, String objectKey) {
        String prefix = getPrefix();
        String relativePath = objectKey.startsWith(prefix) ? objectKey.substring(prefix.length()) : objectKey;
        return new FileReference(directory.getDeviceHandle(), relativePath);
    }
}
