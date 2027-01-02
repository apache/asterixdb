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
package org.apache.asterix.cloud;

import java.io.File;
import java.io.RandomAccessFile;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.asterix.cloud.clients.ICloudClient;
import org.apache.asterix.cloud.clients.ICloudGuardian;
import org.apache.asterix.common.config.CloudProperties;
import org.apache.asterix.common.config.PropertiesAccessor;
import org.apache.asterix.common.metadata.NamespacePathResolver;
import org.apache.asterix.common.utils.Partitions;
import org.apache.hyracks.api.dataflow.value.IBinaryComparatorFactory;
import org.apache.hyracks.api.dataflow.value.ISerializerDeserializer;
import org.apache.hyracks.api.dataflow.value.ITypeTraits;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.control.common.config.ConfigManager;
import org.apache.hyracks.control.common.controllers.NCConfig;
import org.apache.hyracks.control.nc.io.DefaultDeviceResolver;
import org.apache.hyracks.control.nc.io.IOManager;
import org.apache.hyracks.dataflow.common.comm.io.ArrayTupleBuilder;
import org.apache.hyracks.dataflow.common.comm.io.ArrayTupleReference;
import org.apache.hyracks.dataflow.common.data.marshalling.IntegerSerializerDeserializer;
import org.apache.hyracks.dataflow.common.utils.SerdeUtils;
import org.apache.hyracks.dataflow.common.utils.TupleUtils;
import org.apache.hyracks.storage.am.btree.impls.RangePredicate;
import org.apache.hyracks.storage.am.common.api.ITreeIndexFrame;
import org.apache.hyracks.storage.am.common.frames.LIFOMetaDataFrame;
import org.apache.hyracks.storage.am.common.freepage.AppendOnlyLinkedMetadataPageManagerFactory;
import org.apache.hyracks.storage.am.common.impls.NoOpIndexAccessParameters;
import org.apache.hyracks.storage.am.lsm.btree.impls.LSMBTree;
import org.apache.hyracks.storage.am.lsm.btree.utils.LSMBTreeUtil;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIndexAccessor;
import org.apache.hyracks.storage.am.lsm.common.api.IVirtualBufferCache;
import org.apache.hyracks.storage.am.lsm.common.impls.NoMergePolicy;
import org.apache.hyracks.storage.am.lsm.common.impls.NoOpIOOperationCallbackFactory;
import org.apache.hyracks.storage.am.lsm.common.impls.NoOpPageWriteCallbackFactory;
import org.apache.hyracks.storage.am.lsm.common.impls.SynchronousSchedulerProvider;
import org.apache.hyracks.storage.am.lsm.common.impls.ThreadCountingTracker;
import org.apache.hyracks.storage.am.lsm.common.impls.VirtualBufferCache;
import org.apache.hyracks.storage.common.IIndexCursor;
import org.apache.hyracks.storage.common.buffercache.BufferCache;
import org.apache.hyracks.storage.common.buffercache.ClockPageReplacementStrategy;
import org.apache.hyracks.storage.common.buffercache.DefaultDiskCachedPageAllocator;
import org.apache.hyracks.storage.common.buffercache.DelayPageCleanerPolicy;
import org.apache.hyracks.storage.common.buffercache.HeapBufferAllocator;
import org.apache.hyracks.storage.common.buffercache.context.read.DefaultBufferCacheReadContextProvider;
import org.apache.hyracks.storage.common.compression.NoOpCompressorDecompressorFactory;
import org.apache.hyracks.storage.common.compression.SnappyCompressorDecompressorFactory;
import org.apache.hyracks.storage.common.file.FileMapManager;
import org.apache.hyracks.util.trace.ITracer;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import akka.http.scaladsl.Http;
import io.findify.s3mock.S3Mock;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Object;

/**
 * Opens an index whose local files are not what the cloud storage has. The local files are only a cache, so whatever
 * state a crash or a failed download left them in, opening must not delete what is complete in the cloud storage.
 */
@RunWith(Parameterized.class)
public class IndexOpenKeepsCloudFilesTest {
    private static final String BUCKET = "index-open";
    private static final String REGION = "us-west-2";
    private static final String INDEX_PATH = "storage/partition_0/Default/ds/0/ds";
    private static final int PAGE_SIZE = 4096;
    private static final int ROWS_PER_COMPONENT = 5000;
    private static final int COMPONENTS = 2;
    private static final ISerializerDeserializer<?>[] SERDES =
            { IntegerSerializerDeserializer.INSTANCE, IntegerSerializerDeserializer.INSTANCE };

    @Parameterized.Parameters(name = "compressed={0}")
    public static Object[] compressed() {
        return new Object[] { false, true };
    }

    @Parameterized.Parameter
    public boolean compressed;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private S3Mock server;
    private S3Client s3;
    private CloudProperties cloudProperties;
    private RuntimeException readFailure;
    private final List<Node> nodes = new ArrayList<>();
    private Set<String> uploaded;

    @Before
    public void setUp() throws Exception {
        server = new S3Mock.Builder().withPort(0).withInMemoryBackend().build();
        Http.ServerBinding binding = server.start();
        String endpoint = "http://127.0.0.1:" + binding.localAddress().getPort();
        s3 = S3Client.builder().region(Region.of(REGION)).endpointOverride(URI.create(endpoint)).forcePathStyle(true)
                .credentialsProvider(AnonymousCredentialsProvider.create()).build();
        s3.createBucket(b -> b.bucket(BUCKET));

        ConfigManager configManager = new ConfigManager();
        configManager.register(CloudProperties.Option.values());
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_SCHEME, "s3");
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_BUCKET, BUCKET);
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_REGION, REGION);
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_ENDPOINT, endpoint);
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_ANONYMOUS_AUTH, true);
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_S3_PARALLEL_DOWNLOADER_CLIENT_TYPE, "async");
        // the mock server stores nothing of an upload that carries the SDK's default checksum
        configManager.set(CloudProperties.Option.CLOUD_STORAGE_S3_CHECKSUM_BEHAVIOR, "when_required");
        configManager.processConfig();
        cloudProperties = new CloudProperties(PropertiesAccessor.getInstance(configManager.getAppConfig()));

        Node writer = new Node(folder.newFolder());
        writer.index.create();
        writer.index.activate();
        for (int component = 0; component < COMPONENTS; component++) {
            writer.insert(component * ROWS_PER_COMPONENT, ROWS_PER_COMPONENT);
        }
        writer.index.deactivate();
        uploaded = cloudFiles();
        // a tree and its bloom filter for each component, and the tree's look-aside file if it is compressed
        Assert.assertEquals(uploaded.toString(), (compressed ? 3 : 2) * COMPONENTS, uploaded.size());
    }

    @After
    public void tearDown() throws Exception {
        for (Node node : nodes) {
            node.close();
        }
        s3.close();
        server.shutdown();
    }

    @Test
    public void failsToOpenADamagedLocalFile() throws Exception {
        File device = deviceWithAllFiles();
        Node damaged = new Node(device);
        damaged.clear(tree(1));
        failsToOpen(damaged);
        damaged.close();

        damaged.delete(tree(1));
        Node repaired = new Node(device);
        repaired.index.activate();
        Assert.assertEquals(COMPONENTS * ROWS_PER_COMPONENT, repaired.countRows());
        Assert.assertEquals(uploaded, cloudFiles());
    }

    @Test
    public void failsToOpenAnEmptyLocalFile() throws Exception {
        File device = deviceWithAllFiles();
        Node node = new Node(device);
        node.setLength(tree(1), 0);
        failsToOpen(node);
        node.close();

        // a local file of another size than the persisted one is downloaded again
        Node restarted = new Node(device);
        restarted.index.activate();
        Assert.assertEquals(COMPONENTS * ROWS_PER_COMPONENT, restarted.countRows());
        Assert.assertEquals(uploaded, cloudFiles());
    }

    @Test
    public void failsToOpenAnotherFormatVersion() throws Exception {
        // the version is where it can be written in place only if the pages are not compressed
        Assume.assumeFalse(compressed);
        File device = deviceWithAllFiles();
        Node node = new Node(device);
        try (RandomAccessFile raf = new RandomAccessFile(node.file(tree(1)), "rw")) {
            raf.seek(raf.length() - PAGE_SIZE + MetadataFrame.versionOffset());
            Assert.assertEquals(ITreeIndexFrame.Constants.VERSION, raf.readInt());
            raf.seek(raf.getFilePointer() - Integer.BYTES);
            raf.writeInt(ITreeIndexFrame.Constants.VERSION + 1);
        }
        failsToOpen(node);
    }

    @Test
    public void failsToOpenWithoutATreeThatTheCloudStorageHas() throws Exception {
        Node node = new Node(deviceWithAllFiles());
        node.delete(tree(1));
        failsToOpen(node);
    }

    @Test
    public void finishesAnInterruptedDelete() throws Exception {
        Assume.assumeTrue(compressed);
        // the look-aside file is deleted before its tree
        s3.deleteObject(b -> b.bucket(BUCKET).key(tree(0) + ".dic"));

        Node node = new Node(folder.newFolder());
        node.index.activate();

        Assert.assertEquals(ROWS_PER_COMPONENT, node.countRows());
        Assert.assertEquals(uploaded.stream().filter(key -> !key.contains("/0_0_")).collect(Collectors.toSet()),
                cloudFiles());
    }

    @Test
    public void deletesNothingWhenTheCloudStorageCannotBeChecked() throws Exception {
        Node node = new Node(deviceWithAllFiles());
        node.clear(tree(1));
        readFailure = new IllegalStateException("no access");
        Assert.assertThrows(Exception.class, node.index::activate);
        readFailure = null;
        Assert.assertEquals(uploaded, cloudFiles());
    }

    private File deviceWithAllFiles() throws Exception {
        File device = folder.newFolder();
        Node node = new Node(device);
        node.index.activate();
        node.close();
        return device;
    }

    private void failsToOpen(Node node) {
        // the second attempt must not find what the first one read still cached
        for (int attempt = 0; attempt < 2; attempt++) {
            Assert.assertThrows(HyracksDataException.class, node.index::activate);
            Assert.assertEquals(uploaded, cloudFiles());
        }
    }

    private static String tree(int component) {
        return INDEX_PATH + "/" + component + "_" + component + "_b";
    }

    private Set<String> cloudFiles() {
        return s3.listObjectsV2(b -> b.bucket(BUCKET)).contents().stream().map(S3Object::key)
                .collect(Collectors.toCollection(TreeSet::new));
    }

    /**
     * What a node process holds: a new one over the same device directory is that node restarted.
     */
    private final class Node {
        private final IOManager localIoManager;
        private final LazyCloudIOManager ioManager;
        private final BufferCache bufferCache;
        private final LSMBTree index;
        private boolean closed;

        private Node(File device) throws Exception {
            localIoManager = new IOManager(Collections.singletonList(new IODeviceHandle(device, "workspace")),
                    new DefaultDeviceResolver(), 1, 10);
            ioManager = new LazyCloudIOManager(localIoManager, cloudProperties, new NamespacePathResolver(false), true,
                    new Guardian());
            FileReference partition = ioManager.resolve("storage/partition_0");
            ioManager.bootstrap(Partitions.singleton(0),
                    partition.getFile().exists() ? List.of(partition) : Collections.emptyList(), false, -1, false);
            bufferCache = new BufferCache(ioManager,
                    new ClockPageReplacementStrategy(new HeapBufferAllocator(), DefaultDiskCachedPageAllocator.INSTANCE,
                            PAGE_SIZE, 100),
                    new DelayPageCleanerPolicy(1000), new FileMapManager(), 100, 10, Thread::new, new HashMap<>(),
                    DefaultBufferCacheReadContextProvider.DEFAULT);
            List<IVirtualBufferCache> virtualBufferCaches = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                virtualBufferCaches.add(new VirtualBufferCache(new HeapBufferAllocator(), PAGE_SIZE, 1000));
            }
            ITypeTraits[] typeTraits = SerdeUtils.serdesToTypeTraits(SERDES);
            IBinaryComparatorFactory[] comparators = SerdeUtils.serdesToComparatorFactories(SERDES, 1);
            index = LSMBTreeUtil.createLSMTree(new NCConfig(null), ioManager, virtualBufferCaches,
                    ioManager.resolve(INDEX_PATH), bufferCache, typeTraits, comparators, new int[] { 0 }, 0.01,
                    new NoMergePolicy(), new ThreadCountingTracker(),
                    SynchronousSchedulerProvider.INSTANCE.getIoScheduler(null), NoOpIOOperationCallbackFactory.INSTANCE,
                    NoOpPageWriteCallbackFactory.INSTANCE, true, null, null, null, null, true,
                    AppendOnlyLinkedMetadataPageManagerFactory.INSTANCE, false, ITracer.NONE,
                    compressed ? new SnappyCompressorDecompressorFactory() : NoOpCompressorDecompressorFactory.INSTANCE,
                    true, null, null);
            nodes.add(this);
        }

        private void insert(int firstKey, int rows) throws HyracksDataException {
            ILSMIndexAccessor accessor = index.createAccessor(NoOpIndexAccessParameters.INSTANCE);
            ArrayTupleBuilder builder = new ArrayTupleBuilder(SERDES.length);
            ArrayTupleReference tuple = new ArrayTupleReference();
            for (int key = firstKey; key < firstKey + rows; key++) {
                TupleUtils.createIntegerTuple(builder, tuple, key, key);
                accessor.insert(tuple);
            }
            accessor.scheduleFlush();
        }

        private int countRows() throws HyracksDataException {
            ILSMIndexAccessor accessor = index.createAccessor(NoOpIndexAccessParameters.INSTANCE);
            IIndexCursor cursor = accessor.createSearchCursor(false);
            int rows = 0;
            try {
                accessor.search(cursor, new RangePredicate(null, null, true, true, null, null));
                try {
                    while (cursor.hasNext()) {
                        cursor.next();
                        rows++;
                    }
                } finally {
                    cursor.close();
                }
            } finally {
                cursor.destroy();
            }
            return rows;
        }

        private File file(String path) {
            return localIoManager.resolve(path).getFile();
        }

        private void setLength(String path, long length) throws Exception {
            File file = file(path);
            Assert.assertTrue(file.getParentFile().isDirectory() || file.getParentFile().mkdirs());
            try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
                raf.setLength(length);
            }
        }

        private void clear(String path) throws Exception {
            long length = file(path).length();
            setLength(path, 0);
            setLength(path, length);
        }

        private void delete(String path) {
            Assert.assertTrue(file(path).delete());
        }

        private void close() throws Exception {
            if (!closed) {
                closed = true;
                index.deactivate();
                bufferCache.close();
                ioManager.close();
                localIoManager.close();
            }
        }
    }

    private static final class MetadataFrame extends LIFOMetaDataFrame {
        private static int versionOffset() {
            return STORAGE_VERSION_OFFSET;
        }
    }

    /**
     * Refuses reads while {@link #readFailure} is set.
     */
    private final class Guardian implements ICloudGuardian {
        @Override
        public void checkReadAccess(String bucket, String path) {
            if (readFailure != null) {
                throw readFailure;
            }
        }

        @Override
        public void checkIsolatedWriteAccess(String bucket, String path) {
            // allowed
        }

        @Override
        public void checkWriteAccess(String bucket, String path) {
            // allowed
        }

        @Override
        public void setCloudClient(ICloudClient cloudClient) {
            // not needed
        }

        @Override
        public long getCloudAccessTtl(TimeUnit timeUnit) {
            return Long.MAX_VALUE;
        }
    }
}
