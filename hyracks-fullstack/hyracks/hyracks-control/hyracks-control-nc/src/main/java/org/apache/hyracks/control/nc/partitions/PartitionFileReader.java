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
package org.apache.hyracks.control.nc.partitions;

import java.nio.ByteBuffer;

import org.apache.commons.io.FileUtils;
import org.apache.hyracks.api.comm.IFrameWriter;
import org.apache.hyracks.api.context.IHyracksCommonContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IFileHandle;
import org.apache.hyracks.api.io.IIOManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class PartitionFileReader implements Runnable {
    private static final Logger LOGGER = LogManager.getLogger();

    private final IHyracksCommonContext ctx;
    private final FileReference partitionFile;
    private final IIOManager ioManager;
    private final IFrameWriter writer;
    private final boolean deleteFile;

    public PartitionFileReader(IHyracksCommonContext ctx, FileReference partitionFile, IIOManager ioManager,
            IFrameWriter writer, boolean deleteFile) {
        this.ctx = ctx;
        this.partitionFile = partitionFile;
        this.ioManager = ioManager;
        this.writer = writer;
        this.deleteFile = deleteFile;
    }

    @Override
    public void run() {
        try {
            // opened before the file, so that a file which cannot be read still reaches the consumer as a failure
            writer.open();
            try {
                if (partitionFile != null) {
                    sendFile();
                }
            } catch (Exception e) {
                try {
                    writer.fail();
                } catch (Exception failException) {
                    e.addSuppressed(failException);
                }
                throw e;
            } finally {
                writer.close();
            }
        } catch (Exception e) {
            // This runs on the node's executor, whose uncaught exception handler halts the node. Cancelling a job
            // routinely aborts the consumer's channel mid-stream, or removes the file before it is opened; the
            // consumer has been failed above, so the failure ends here.
            LOGGER.warn("failed to send partition file {}", partitionFile, e);
        }
    }

    private void sendFile() throws HyracksDataException {
        try {
            IFileHandle fh = ioManager.open(partitionFile, IIOManager.FileReadWriteMode.READ_ONLY,
                    IIOManager.FileSyncMode.METADATA_ASYNC_DATA_ASYNC);
            try {
                long offset = 0;
                ByteBuffer buffer = ctx.allocateFrame();
                while (true) {
                    buffer.clear();
                    long size = ioManager.syncRead(fh, offset, buffer);
                    if (size < 0) {
                        break;
                    } else if (size < buffer.capacity()) {
                        throw new HyracksDataException("Premature end of file");
                    }
                    offset += size;
                    buffer.flip();
                    writer.nextFrame(buffer);
                }
            } finally {
                ioManager.close(fh);
            }
        } finally {
            if (deleteFile) {
                FileUtils.deleteQuietly(partitionFile.getFile());
            }
        }
    }
}
