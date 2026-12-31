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
package org.apache.asterix.cloud.lazy;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.apache.asterix.cloud.CloudFileHandle;
import org.apache.asterix.cloud.UncachedFileReference;
import org.apache.asterix.cloud.clients.ICloudClient;
import org.apache.asterix.cloud.clients.IParallelDownloader;
import org.apache.asterix.cloud.lazy.accessor.SelectiveCloudAccessor;
import org.apache.asterix.common.utils.Partitions;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.control.nc.io.DefaultDeviceResolver;
import org.apache.hyracks.control.nc.io.IOManager;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A download that fails part way leaves partial files behind. They must stay known as not downloaded, with the size
 * they have in the cloud storage, until a download succeeds or they are deleted.
 */
public class PartialDownloadTest {
    private static final String INDEX = "storage/partition_0/Default/ds/0/ds";
    private static final byte[] CONTENT = new byte[3 * 4096];
    private static final int PARTIAL = 4096;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private IOManager ioManager;
    private Downloader downloader;
    private FileReference file;
    private ParallelCacher cacher;
    private SelectiveCloudAccessor accessor;

    @Before
    public void setUp() throws Exception {
        Arrays.fill(CONTENT, (byte) 7);
        IODeviceHandle device = new IODeviceHandle(folder.getRoot(), "workspace");
        ioManager = new IOManager(Collections.singletonList(device), new DefaultDeviceResolver(), 1, 10);
        downloader = new Downloader();
        file = new UncachedFileReference(device, INDEX + "/0_0_b", CONTENT.length);
        cacher = new ParallelCacher(downloader, List.of(file), false);
        ICloudClient cloudClient = (ICloudClient) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { ICloudClient.class }, (proxy, method, args) -> null);
        accessor = new SelectiveCloudAccessor(cloudClient, "bucket", ioManager, Partitions.singleton(0), null, cacher);
        Files.createDirectories(file.getFile().getParentFile().toPath());
    }

    @After
    public void tearDown() throws IOException {
        ioManager.close();
    }

    @Test
    public void nextOpenDownloadsAgain() throws Exception {
        failToOpen();
        downloader.fail = false;
        open();
        Assert.assertArrayEquals(CONTENT, Files.readAllBytes(file.getFile().toPath()));
        Assert.assertEquals(0, cacher.getUncachedFileCount());
    }

    @Test
    public void nextOpenReplacesPartialFileWithOneOfHoles() throws Exception {
        failToOpen();
        file.setHolesAllowed();
        open();
        Assert.assertArrayEquals(new byte[CONTENT.length], Files.readAllBytes(file.getFile().toPath()));
        Assert.assertEquals(0, cacher.getUncachedFileCount());
    }

    @Test
    public void evictingAPartialFileKeepsItsCloudSize() throws Exception {
        failToOpen();
        accessor.doEvict(ioManager.resolve(INDEX));
        Assert.assertFalse(file.getFile().exists());
        Assert.assertEquals(CONTENT.length, cacher.getSize(file));
    }

    @Test
    public void deletingAPartialFileForgetsIt() throws Exception {
        failToOpen();
        accessor.doDelete(file);
        Assert.assertFalse(accessor.doExists(file));
        Assert.assertEquals(0, cacher.getUncachedFileCount());
    }

    private void failToOpen() {
        Assert.assertThrows(HyracksDataException.class, this::open);
        Assert.assertEquals(PARTIAL, file.getFile().length());
        Assert.assertEquals(1, cacher.getUncachedFileCount());
    }

    private void open() throws HyracksDataException {
        accessor.doOnOpen(new CloudFileHandle(file, null));
    }

    private static final class Downloader implements IParallelDownloader {
        private boolean fail = true;

        @Override
        public void downloadFiles(Collection<FileReference> toDownload) throws HyracksDataException {
            try {
                for (FileReference fileRef : toDownload) {
                    Files.write(fileRef.getFile().toPath(), Arrays.copyOf(CONTENT, fail ? PARTIAL : CONTENT.length));
                }
            } catch (IOException e) {
                throw HyracksDataException.create(e);
            }
            if (fail) {
                throw new HyracksDataException("connection reset");
            }
        }

        @Override
        public void downloadDirectoriesWithRetry(Collection<FileReference> toDownload) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
            // nothing to release
        }
    }
}
