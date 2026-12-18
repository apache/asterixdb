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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.FileNotFoundException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.hyracks.api.comm.IFrameWriter;
import org.apache.hyracks.api.context.IHyracksCommonContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IFileHandle;
import org.apache.hyracks.api.io.IIOManager;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

public class PartitionFileReaderTest {
    private static final int FRAME_SIZE = 64;
    private static final int FRAMES = 3;

    private IHyracksCommonContext ctx;
    private IIOManager ioManager;
    private IFileHandle handle;
    private FileReference fileRef;
    private File file;
    private byte[] content;

    @Before
    public void setUp() throws Exception {
        content = new byte[FRAME_SIZE * FRAMES];
        for (int i = 0; i < content.length; i++) {
            content[i] = (byte) i;
        }
        file = File.createTempFile("partition", ".waf");
        Files.write(file.toPath(), content);

        ctx = mock(IHyracksCommonContext.class);
        when(ctx.allocateFrame()).thenAnswer(inv -> ByteBuffer.allocate(FRAME_SIZE));
        fileRef = mock(FileReference.class);
        when(fileRef.getFile()).thenReturn(file);
        handle = mock(IFileHandle.class);
        ioManager = mock(IIOManager.class);
        when(ioManager.open(any(), any(), any())).thenReturn(handle);
        when(ioManager.syncRead(any(), anyLong(), any())).thenAnswer(inv -> {
            long offset = inv.getArgument(1);
            ByteBuffer buffer = inv.getArgument(2);
            if (offset >= content.length) {
                return -1;
            }
            int length = (int) Math.min(buffer.remaining(), content.length - offset);
            buffer.put(content, (int) offset, length);
            return length;
        });
    }

    @After
    public void tearDown() {
        file.delete();
    }

    @Test
    public void sendsWholeFile() throws Exception {
        RecordingWriter writer = new RecordingWriter(-1, null);
        new PartitionFileReader(ctx, fileRef, ioManager, writer, true).run();

        Assert.assertEquals(Arrays.asList("open", "frame", "frame", "frame", "close"), writer.events);
        Assert.assertArrayEquals(content, writer.received());
        verify(ioManager).close(handle);
        Assert.assertFalse("file should be deleted", file.exists());
    }

    @Test
    public void keepsFileWhenNotAskedToDelete() throws Exception {
        new PartitionFileReader(ctx, fileRef, ioManager, new RecordingWriter(-1, null), false).run();
        Assert.assertTrue(file.exists());
    }

    @Test
    public void nullFileOpensAndClosesWriter() throws Exception {
        RecordingWriter writer = new RecordingWriter(-1, null);
        new PartitionFileReader(ctx, null, ioManager, writer, true).run();

        Assert.assertEquals(Arrays.asList("open", "close"), writer.events);
        verify(ioManager, never()).open(any(), any(), any());
    }

    @Test
    public void abortedChannelFailsWriterWithoutThrowing() throws Exception {
        // the receiver aborting mid-send is what a cancelled job does; it must not escape run(), whose executor
        // halts the node on an uncaught exception
        RecordingWriter writer = new RecordingWriter(1, new HyracksDataException("Connection has been aborted"));
        new PartitionFileReader(ctx, fileRef, ioManager, writer, true).run();

        Assert.assertEquals(Arrays.asList("open", "frame", "frame", "fail", "close"), writer.events);
        verify(ioManager).close(handle);
        Assert.assertFalse("file should be deleted", file.exists());
    }

    @Test
    public void missingFileFailsWriterWithoutThrowing() throws Exception {
        when(ioManager.open(any(), any(), any()))
                .thenThrow(HyracksDataException.create(new FileNotFoundException(file.getPath())));
        RecordingWriter writer = new RecordingWriter(-1, null);
        new PartitionFileReader(ctx, fileRef, ioManager, writer, true).run();

        Assert.assertEquals(Arrays.asList("open", "fail", "close"), writer.events);
        verify(ioManager, never()).close(any());
    }

    @Test
    public void truncatedFileFailsWriterWithoutThrowing() throws Exception {
        content = Arrays.copyOf(content, FRAME_SIZE + 1);
        RecordingWriter writer = new RecordingWriter(-1, null);
        new PartitionFileReader(ctx, fileRef, ioManager, writer, true).run();

        Assert.assertEquals(Arrays.asList("open", "frame", "fail", "close"), writer.events);
        verify(ioManager).close(handle);
    }

    @Test
    public void failingFailStillClosesWriter() throws Exception {
        RecordingWriter writer = new RecordingWriter(0, new HyracksDataException("Connection has been aborted"));
        writer.failException = new HyracksDataException("fail failed");
        new PartitionFileReader(ctx, fileRef, ioManager, writer, true).run();

        Assert.assertEquals(Arrays.asList("open", "frame", "fail", "close"), writer.events);
    }

    @Test
    public void errorIsNotSwallowed() throws Exception {
        // an Error such as OutOfMemoryError should still reach the executor's handler
        OutOfMemoryError oom = new OutOfMemoryError("test");
        RecordingWriter writer = new RecordingWriter(0, oom);
        try {
            new PartitionFileReader(ctx, fileRef, ioManager, writer, true).run();
            Assert.fail("expected the Error to propagate");
        } catch (OutOfMemoryError e) {
            Assert.assertSame(oom, e);
        }
        Assert.assertEquals(Arrays.asList("open", "frame", "close"), writer.events);
        verify(ioManager).close(handle);
    }

    private static class RecordingWriter implements IFrameWriter {
        private final List<String> events = new ArrayList<>();
        private final List<byte[]> frames = new ArrayList<>();
        private final int throwAtFrame;
        private final Throwable frameException;
        private HyracksDataException failException;

        private RecordingWriter(int throwAtFrame, Throwable frameException) {
            this.throwAtFrame = throwAtFrame;
            this.frameException = frameException;
        }

        @Override
        public void open() {
            events.add("open");
        }

        @Override
        public void nextFrame(ByteBuffer buffer) throws HyracksDataException {
            events.add("frame");
            if (frames.size() == throwAtFrame) {
                if (frameException instanceof HyracksDataException) {
                    throw (HyracksDataException) frameException;
                }
                throw (Error) frameException;
            }
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            frames.add(bytes);
        }

        @Override
        public void fail() throws HyracksDataException {
            events.add("fail");
            if (failException != null) {
                throw failException;
            }
        }

        @Override
        public void close() {
            events.add("close");
        }

        private byte[] received() {
            ByteBuffer all = ByteBuffer.allocate(frames.stream().mapToInt(f -> f.length).sum());
            frames.forEach(all::put);
            return all.array();
        }
    }
}
