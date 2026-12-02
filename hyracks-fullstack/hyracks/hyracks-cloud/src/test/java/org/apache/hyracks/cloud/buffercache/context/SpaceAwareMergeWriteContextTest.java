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
package org.apache.hyracks.cloud.buffercache.context;

import static org.apache.hyracks.cloud.test.RowFileFixture.FRAMES;
import static org.apache.hyracks.cloud.test.RowFileFixture.LARGE_PAGE_ID;
import static org.apache.hyracks.cloud.test.RowFileFixture.cloudContext;
import static org.apache.hyracks.cloud.test.RowFileFixture.largePage;
import static org.apache.hyracks.cloud.test.RowFileFixture.ordinaryPage;
import static org.apache.hyracks.storage.common.buffercache.IBufferCache.RESERVED_HEADER_BYTES;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IFileHandle;
import org.apache.hyracks.api.io.IIOManager;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.cloud.test.FakeCloudIOManager;
import org.apache.hyracks.cloud.test.RowFileFixture;
import org.apache.hyracks.storage.am.common.api.ITreeIndexMetadataFrame;
import org.apache.hyracks.storage.am.common.frames.LIFOMetaDataFrameFactory;
import org.apache.hyracks.storage.am.common.freepage.AppendOnlyLinkedMetadataPageManager;
import org.apache.hyracks.storage.common.buffercache.BufferCache;
import org.apache.hyracks.storage.common.buffercache.HaltOnFailureCallback;
import org.apache.hyracks.storage.common.buffercache.ICachedPage;
import org.apache.hyracks.storage.common.buffercache.IFIFOPageWriter;
import org.apache.hyracks.storage.common.buffercache.NoOpPageWriteCallback;
import org.apache.hyracks.storage.common.buffercache.context.IBufferCacheWriteContext;
import org.apache.hyracks.storage.common.buffercache.context.read.DefaultBufferCacheReadContextProvider;
import org.apache.hyracks.storage.common.compression.SnappyCompressorDecompressor;
import org.apache.hyracks.storage.common.compression.file.CompressedFileReference;
import org.apache.hyracks.storage.common.compression.file.ICompressedPageWriter;
import org.apache.hyracks.storage.common.disk.IPhysicalDrive;
import org.apache.hyracks.storage.common.file.BufferedFileHandle;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A merge's output pages are written to the local drive while it has space, and to cloud storage only once it has
 * none, leaving holes in the local file.
 */
public class SpaceAwareMergeWriteContextTest {
    private static final int PAGE = 4096;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private FakeCloudIOManager ioManager;
    private RowFileFixture fixture;

    @Before
    public void setUp() throws Exception {
        ioManager =
                new FakeCloudIOManager(Collections.singletonList(new IODeviceHandle(folder.getRoot(), "workspace")));
        fixture = new RowFileFixture(ioManager);
    }

    @After
    public void tearDown() throws Exception {
        ioManager.close();
    }

    @Test
    public void pagesStayLocalWhileTheDriveHasSpaceAndGoToCloudStorageOnlyAfter() throws Exception {
        AtomicBoolean hasSpace = new AtomicBoolean(true);
        IBufferCacheWriteContext context = new SpaceAwareMergeWriteContext(drive(hasSpace::get));
        FileReference file = ioManager.resolve("merged");
        Files.createFile(file.getFile().toPath());
        IFileHandle handle = ioManager.open(file, IIOManager.FileReadWriteMode.READ_WRITE,
                IIOManager.FileSyncMode.METADATA_ASYNC_DATA_ASYNC);
        try {
            context.write(ioManager, handle, 0, ByteBuffer.wrap(page(1)));
            hasSpace.set(false);
            context.write(ioManager, handle, PAGE, ByteBuffer.wrap(page(2)));
            hasSpace.set(true);
            context.write(ioManager, handle, 2 * PAGE, ByteBuffer.wrap(page(3)));
        } finally {
            ioManager.close(handle);
        }

        Assert.assertEquals(1, ioManager.cloudWrites.size());
        Assert.assertArrayEquals(new long[] { PAGE, PAGE }, ioManager.cloudWrites.get(0));
        byte[] local = Files.readAllBytes(file.getFile().toPath());
        Assert.assertArrayEquals(page(1), Arrays.copyOfRange(local, 0, PAGE));
        Assert.assertArrayEquals("a page written to cloud storage only is a hole locally", new byte[PAGE],
                Arrays.copyOfRange(local, PAGE, 2 * PAGE));
        Assert.assertArrayEquals(page(3), Arrays.copyOfRange(local, 2 * PAGE, 3 * PAGE));
        byte[] uploaded = ioManager.uploaded.get(file.getRelativePath());
        Assert.assertEquals("every page reaches cloud storage, kept locally or not", 3 * PAGE, uploaded.length);
        for (int i = 0; i < 3; i++) {
            Assert.assertArrayEquals(page(i + 1), Arrays.copyOfRange(uploaded, i * PAGE, (i + 1) * PAGE));
        }
    }

    @Test
    public void theCloudReadContextGivesMergesASpaceAwareWriteContext() {
        Assert.assertTrue(new DefaultCloudReadContext(drive(() -> true), 0L)
                .getMergeWriteContext() instanceof SpaceAwareMergeWriteContext);
    }

    @Test
    public void aFileWithPagesWrittenToCloudStorageOnlyReadsBackWhole() throws Exception {
        // what the drive answers, write after write
        boolean[][] patterns = { { false }, { true, false }, { false, true } };
        int extraBlockPageId = LARGE_PAGE_ID + 1;
        int lastPageId = extraBlockPageId + FRAMES - 1;
        for (boolean compressed : new boolean[] { false, true }) {
            for (boolean[] pattern : patterns) {
                AtomicInteger writes = new AtomicInteger();
                IBufferCacheWriteContext context = new SpaceAwareMergeWriteContext(
                        drive(() -> pattern[writes.getAndIncrement() % pattern.length]));
                FileReference file = fixture.write(compressed, extraBlockPageId, context);
                Assert.assertEquals("the local file must reach as far as its cloud copy",
                        ioManager.remote.get(file.getRelativePath()).length, file.getFile().length());
                Assert.assertArrayEquals(ordinaryPage(0), fixture.readPage(file, cloudContext(true), 0, 1));
                Assert.assertArrayEquals(largePage(),
                        fixture.readPage(file, cloudContext(true), LARGE_PAGE_ID, FRAMES));
                Assert.assertArrayEquals(ordinaryPage(lastPageId),
                        fixture.readPage(file, cloudContext(true), lastPageId, 1));
            }
        }
    }

    /**
     * A hole past the local end of a file is not recognised as one, so a merged B-tree must end with pages written
     * locally: its metadata pages, which its page manager writes last, locally, whatever the merge wrote through.
     */
    @Test
    public void aMergedBTreeEndsLocallyWithItsMetadataPages() throws Exception {
        int dataPages = 3;
        int rootPageId = dataPages - 1;
        for (boolean compressed : new boolean[] { false, true }) {
            FileReference file = ioManager.resolve("btree-" + compressed);
            if (compressed) {
                file = new CompressedFileReference(file.getDeviceHandle(), SnappyCompressorDecompressor.INSTANCE,
                        file.getRelativePath(), file.getRelativePath() + ".dic");
            }
            BufferCache bufferCache = fixture.createBufferCache(DefaultBufferCacheReadContextProvider.DEFAULT);
            try {
                int fileId = bufferCache.createFile(file);
                bufferCache.openFile(fileId);
                AppendOnlyLinkedMetadataPageManager pageManager =
                        new AppendOnlyLinkedMetadataPageManager(bufferCache, new LIFOMetaDataFrameFactory());
                pageManager.open(fileId);
                ITreeIndexMetadataFrame metaFrame = pageManager.createMetadataFrame();
                ICompressedPageWriter lafWriter = bufferCache.getCompressedPageWriter(fileId);
                // the drive never has space, so every data page is written to cloud storage only
                IFIFOPageWriter writer = bufferCache.createFIFOWriter(NoOpPageWriteCallback.INSTANCE,
                        HaltOnFailureCallback.INSTANCE, new SpaceAwareMergeWriteContext(drive(() -> false)));
                for (int i = 0; i < dataPages; i++) {
                    int pageId = pageManager.takePage(metaFrame);
                    ICachedPage page = bufferCache.confiscatePage(BufferedFileHandle.getDiskPageId(fileId, pageId));
                    lafWriter.prepareWrite(page);
                    page.getBuffer().put(0, ordinaryPage(pageId));
                    writer.write(page);
                }
                pageManager.setRootPageId(rootPageId);
                pageManager.close(HaltOnFailureCallback.INSTANCE);
                bufferCache.closeFile(fileId);
            } finally {
                bufferCache.close();
            }

            byte[] local = Files.readAllBytes(file.getFile().toPath());
            Assert.assertArrayEquals("the data pages must be holes locally", new byte[RESERVED_HEADER_BYTES],
                    Arrays.copyOf(local, RESERVED_HEADER_BYTES));
            Assert.assertEquals("the local file must end where its cloud copy does",
                    ioManager.uploaded.get(file.getRelativePath()).length, local.length);
            BufferCache reader = fixture.createBufferCache(DefaultBufferCacheReadContextProvider.DEFAULT);
            try {
                int fileId = reader.openFile(RowFileFixture.fresh(file));
                AppendOnlyLinkedMetadataPageManager pageManager =
                        new AppendOnlyLinkedMetadataPageManager(reader, new LIFOMetaDataFrameFactory());
                pageManager.open(fileId);
                Assert.assertEquals("the metadata must be found locally, at the end of the file", rootPageId,
                        pageManager.getRootPageId());
                reader.closeFile(fileId);
            } finally {
                reader.close();
            }
        }
    }

    private static byte[] page(int value) {
        byte[] bytes = new byte[PAGE];
        Arrays.fill(bytes, (byte) value);
        return bytes;
    }

    private static IPhysicalDrive drive(BooleanSupplier hasSpace) {
        return new IPhysicalDrive() {
            @Override
            public boolean computeAndCheckIsPressured() {
                return !hasSpace.getAsBoolean();
            }

            @Override
            public boolean isUnpressured() {
                return hasSpace.getAsBoolean();
            }

            @Override
            public boolean hasSpace() {
                return hasSpace.getAsBoolean();
            }
        };
    }
}
