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
package org.apache.hyracks.dataflow.std.misc;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hyracks.api.comm.IFrame;
import org.apache.hyracks.api.comm.IFrameWriter;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.TaskId;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.WorkspaceFileKind;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.dataflow.common.io.GeneratedRunFileReader;
import org.apache.hyracks.dataflow.common.io.RunFileReader;
import org.apache.hyracks.dataflow.common.io.RunFileWriter;
import org.apache.hyracks.dataflow.std.base.AbstractStateObject;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class MaterializerTaskState extends AbstractStateObject {
    private static final Logger LOGGER = LogManager.getLogger();

    private RunFileWriter out;
    private final AtomicInteger numConsumers = new AtomicInteger(1);

    public MaterializerTaskState(JobId jobId, PartitionedUUID uuid) {
        super(jobId, uuid);
    }

    public MaterializerTaskState(JobId jobId, TaskId taskId) {
        super(jobId, taskId);
    }

    public MaterializerTaskState(JobId jobId, TaskId taskId, int numConsumers) {
        super(jobId, taskId);
        this.numConsumers.set(numConsumers);
    }

    @Override
    public void toBytes(DataOutput out) throws IOException {

    }

    @Override
    public void fromBytes(DataInput in) throws IOException {

    }

    /**
     * Creates the run file and opens it for writing. The task that opens the file should close it, or hand it to a task
     * that does, as soon as it is written. The end of the job closes it otherwise, since a cancelled job may never
     * start the task that was to do so.
     */
    public void open(IHyracksTaskContext ctx) throws HyracksDataException {
        // Registered ahead of the file, whose own registration deletes it: some platforms cannot delete an open file.
        ctx.getJobletContext().registerDeallocatable(this::closeAtJobEnd);
        FileReference file = ctx.getJobletContext()
                .createManagedWorkspaceFile(MaterializerTaskState.class.getSimpleName(), WorkspaceFileKind.MATERIALIZE);
        out = new RunFileWriter(file, ctx.getIoManager());
        out.open();
    }

    public void close() throws HyracksDataException {
        if (out != null) {
            out.close();
        }
    }

    private void closeAtJobEnd() {
        try {
            close();
        } catch (Exception e) {
            // Must not propagate: the joblet would skip the resources registered after this one.
            LOGGER.warn("failed to close run file {} of job {}", out.getFileReference(), getJobId(), e);
        }
    }

    public void appendFrame(ByteBuffer buffer) throws HyracksDataException {
        out.nextFrame(buffer);
    }

    public void writeOut(IFrameWriter writer, IFrame frame, boolean failed) throws HyracksDataException {
        RunFileReader in = null;
        if (out != null) {
            in = out.createReader();
        }
        writer.open();
        try {
            if (failed) {
                writer.fail();
                return;
            }
            if (in != null) {
                in.open();
                try {
                    while (in.nextFrame(frame)) {
                        writer.nextFrame(frame.getBuffer());
                    }
                } finally {
                    in.close();
                }
            }
        } catch (Exception e) {
            writer.fail();
            throw e;
        } finally {
            try {
                writer.close();
            } finally {
                if (numConsumers.decrementAndGet() == 0 && out != null) {
                    out.getFileReference().delete();
                }
            }
        }
    }

    public GeneratedRunFileReader createReader() throws HyracksDataException {
        return out.createReader();
    }

    /**
     * Deletes the backing run file. Consumers that read via {@link #createReader()} (bypassing
     * {@link #writeOut}'s last-consumer accounting) must call this once all readers are closed,
     * or the file leaks until the workspace is purged.
     */
    public void deleteFile() {
        if (out != null) {
            out.getFileReference().delete();
        }
    }
}
