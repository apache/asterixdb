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
package org.apache.asterix.cloud.writer;

import static org.apache.hyracks.api.util.ExceptionUtils.getMessageOrToString;
import static org.apache.hyracks.cloud.util.CloudRetryableRequestUtil.runWithNoRetryOnInterruption;

import org.apache.asterix.cloud.CloudOutputStream;
import org.apache.asterix.cloud.IWriteBufferProvider;
import org.apache.asterix.cloud.WriterSingleBufferProvider;
import org.apache.asterix.cloud.clients.ICloudClient;
import org.apache.asterix.cloud.clients.ICloudWriter;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.exceptions.RuntimeDataException;
import org.apache.asterix.runtime.writer.IExternalFileWriter;
import org.apache.asterix.runtime.writer.IExternalPrinter;
import org.apache.asterix.runtime.writer.WrittenBytes;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.IWarningCollector;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.api.exceptions.Warning;
import org.apache.hyracks.cloud.io.request.ICloudRequest;
import org.apache.hyracks.data.std.api.IValueReference;

import com.google.common.base.Utf8;

abstract class AbstractCloudExternalFileWriter implements IExternalFileWriter {
    private final WrittenBytes writtenBytes = new WrittenBytes();
    private final IExternalPrinter printer;
    private final ICloudClient cloudClient;
    private final String bucket;
    private final boolean partitionedPath;
    private final IWarningCollector warningCollector;
    private final SourceLocation pathSourceLocation;
    private final IWriteBufferProvider bufferProvider;
    private ICloudWriter cloudWriter;

    AbstractCloudExternalFileWriter(IExternalPrinter printer, ICloudClient cloudClient, String bucket,
            boolean partitionedPath, IWarningCollector warningCollector, SourceLocation pathSourceLocation) {
        this.printer = printer;
        this.cloudClient = cloudClient;
        this.bucket = bucket;
        this.partitionedPath = partitionedPath;
        this.warningCollector = warningCollector;
        this.pathSourceLocation = pathSourceLocation;
        bufferProvider = new WriterSingleBufferProvider(cloudClient.getWriteBufferSize());
    }

    @Override
    public final void open() throws HyracksDataException {
        runWithRetryIfSdkException(printer::open);
    }

    @Override
    public void validate(String directory) throws HyracksDataException {
        if (checkAndWarnExceedingMaxLength(directory)) {
            return;
        }

        boolean emptyPrefix = runWithNoRetryOnInterruption(() -> cloudClient.isEmptyPrefix(bucket, directory));
        if (partitionedPath && !emptyPrefix) {
            throw new RuntimeDataException(ErrorCode.DIRECTORY_IS_NOT_EMPTY, pathSourceLocation, directory);
        }
    }

    @Override
    public final boolean newFile(String directory, String fileName) throws HyracksDataException {
        printer.newFile();
        String fullPath = directory + fileName;
        if (checkAndWarnExceedingMaxLength(fullPath)) {
            return false;
        }

        cloudWriter = cloudClient.createWriter(bucket, fullPath, bufferProvider);
        CloudOutputStream outputStream = new CloudOutputStream(cloudWriter);
        printer.newStream(writtenBytes.count(outputStream));

        return true;
    }

    @Override
    public final void write(IValueReference value) throws HyracksDataException {
        try {
            runWithRetryIfSdkException(() -> printer.print(value));
        } catch (HyracksDataException e) {
            throw e;
        } catch (Exception e) {
            if (isSdkException(e)) {
                throw RuntimeDataException.create(ErrorCode.EXTERNAL_SINK_ERROR, e, getMessageOrToString(e));
            }
            throw e;
        }
    }

    @Override
    public final long getBytesWritten() {
        long acceptedBytes = cloudWriter == null ? 0 : cloudWriter.position();
        return Math.max(acceptedBytes, printer.getBytesWritten());
    }

    @Override
    public final long getTotalBytesWritten() {
        return writtenBytes.get();
    }

    @Override
    public final void abort() throws HyracksDataException {
        try {
            if (cloudWriter != null) {
                runWithRetryIfSdkException(cloudWriter::abort);
            }
            runWithRetryIfSdkException(printer::close);
        } catch (HyracksDataException e) {
            throw e;
        } catch (Exception e) {
            if (isSdkException(e)) {
                throw RuntimeDataException.create(ErrorCode.EXTERNAL_SINK_ERROR, e, getMessageOrToString(e));
            }
            throw HyracksDataException.create(e);
        }
    }

    @Override
    public final void close() throws HyracksDataException {
        try {
            runWithRetryIfSdkException(printer::close);
        } catch (HyracksDataException e) {
            throw e;
        } catch (Exception e) {
            if (isSdkException(e)) {
                throw RuntimeDataException.create(ErrorCode.EXTERNAL_SINK_ERROR, e, getMessageOrToString(e));
            }
            throw HyracksDataException.create(e);
        }
    }

    abstract String getAdapterName();

    abstract int getPathMaxLengthInBytes();

    abstract boolean isSdkException(Exception e);

    private void runWithRetryIfSdkException(ICloudRequest request) throws HyracksDataException {
        runWithNoRetryOnInterruption(request, this::isSdkException);
    }

    private boolean checkAndWarnExceedingMaxLength(String fullPath) {
        boolean exceeding = isExceedingMaxLength(fullPath, getPathMaxLengthInBytes());
        if (exceeding && warningCollector.shouldWarn()) {
            warningCollector.warn(Warning.of(pathSourceLocation, ErrorCode.WRITE_PATH_LENGTH_EXCEEDS_MAX_LENGTH,
                    fullPath, getPathMaxLengthInBytes(), getAdapterName()));
        }
        return exceeding;
    }

    static boolean isExceedingMaxLength(String path, int maxLength) {
        return Utf8.encodedLength(path) >= maxLength;
    }
}
