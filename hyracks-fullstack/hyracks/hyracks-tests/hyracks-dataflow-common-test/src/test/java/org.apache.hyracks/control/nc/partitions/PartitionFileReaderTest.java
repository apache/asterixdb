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
import java.util.ArrayList;
import java.util.List;

import org.apache.hyracks.api.comm.IFrameWriter;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.api.io.WorkspaceFileKind;
import org.apache.hyracks.control.nc.io.DefaultDeviceResolver;
import org.apache.hyracks.control.nc.io.IOManager;
import org.apache.hyracks.dataflow.common.io.RunFileWriter;
import org.apache.hyracks.test.support.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Checks that a failure to send a partition file reaches the consumer, and never escapes {@code run()}: the reader runs
 * directly on an NC executor thread, where an uncaught exception halts the node.
 */
public class PartitionFileReaderTest {

    private static final int FRAME_SIZE = 4096;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private IOManager ioManager;
    private IHyracksTaskContext ctx;

    @Before
    public void setUp() throws Exception {
        IODeviceHandle device = new IODeviceHandle(folder.newFolder("device"), "workspace");
        ioManager = new IOManager(List.of(device), new DefaultDeviceResolver(), 1, 10);
        ctx = TestUtils.create(FRAME_SIZE);
    }

    @After
    public void tearDown() throws Exception {
        ioManager.close();
    }

    @Test
    public void sendsAndDeletesTheFile() throws Exception {
        FileReference file = createFile(2);
        RecordingWriter writer = new RecordingWriter(Integer.MAX_VALUE);
        new PartitionFileReader(ctx, file, ioManager, writer, true).run();
        Assert.assertEquals(List.of("open", "nextFrame", "nextFrame", "close"), writer.calls);
        Assert.assertFalse(file.getFile().exists());
    }

    @Test
    public void sendsNothingWithoutAFile() {
        RecordingWriter writer = new RecordingWriter(Integer.MAX_VALUE);
        new PartitionFileReader(ctx, null, ioManager, writer, true).run();
        Assert.assertEquals(List.of("open", "close"), writer.calls);
    }

    @Test
    public void failsTheConsumerWhenTheFileIsGone() throws Exception {
        FileReference file = createFile(1);
        Assert.assertTrue(file.delete());
        RecordingWriter writer = new RecordingWriter(Integer.MAX_VALUE);
        new PartitionFileReader(ctx, file, ioManager, writer, true).run();
        Assert.assertEquals(List.of("open", "fail", "close"), writer.calls);
    }

    @Test
    public void survivesAConsumerThatAborts() throws Exception {
        FileReference file = createFile(3);
        RecordingWriter writer = new RecordingWriter(1);
        new PartitionFileReader(ctx, file, ioManager, writer, true).run();
        Assert.assertEquals(List.of("open", "nextFrame", "nextFrame", "fail", "close"), writer.calls);
        Assert.assertFalse(file.getFile().exists());
    }

    private FileReference createFile(int frames) throws HyracksDataException {
        FileReference file = ioManager.createWorkspaceFile("partition", WorkspaceFileKind.EXCHANGE);
        RunFileWriter fileWriter = new RunFileWriter(file, ioManager);
        fileWriter.open();
        for (int i = 0; i < frames; i++) {
            fileWriter.nextFrame(ByteBuffer.allocate(FRAME_SIZE));
        }
        fileWriter.close();
        return file;
    }

    private static class RecordingWriter implements IFrameWriter {

        private final List<String> calls = new ArrayList<>();
        private int framesBeforeAbort;

        private RecordingWriter(int framesBeforeAbort) {
            this.framesBeforeAbort = framesBeforeAbort;
        }

        @Override
        public void open() {
            calls.add("open");
        }

        @Override
        public void nextFrame(ByteBuffer buffer) throws HyracksDataException {
            calls.add("nextFrame");
            if (framesBeforeAbort-- == 0) {
                throw new HyracksDataException("Connection has been aborted");
            }
        }

        @Override
        public void fail() {
            calls.add("fail");
        }

        @Override
        public void close() {
            calls.add("close");
        }
    }
}
