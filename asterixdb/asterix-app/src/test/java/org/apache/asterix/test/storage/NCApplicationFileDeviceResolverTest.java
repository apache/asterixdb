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
package org.apache.asterix.test.storage;

import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import org.apache.asterix.hyracks.bootstrap.NCApplication;
import org.apache.hyracks.api.io.IFileDeviceResolver;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.junit.Test;

/**
 * Covers the node's file device resolver, which places every device-relative path on an IO device by its
 * partition number. Its {@code partition < 0} guard must route both negative values to the first device:
 * the metadata partition ({@code -1}), which has always lived there, and {@code INVALID_PARTITION_ID}
 * ({@code Integer.MIN_VALUE}), which without the guard would land wherever {@code Math.abs(MIN_VALUE % n)}
 * points. That is device 0 only when {@code n} is a power of two, so the guard is tested with three devices.
 * <p>
 * {@code INVALID_PARTITION_ID} is a legitimate input here, not an error: the no-WAL metadata transaction log
 * lives outside the storage root, and every node resolves it. Only an absolute path is rejected.
 */
public class NCApplicationFileDeviceResolverTest {

    private static List<IODeviceHandle> devices(int n) {
        List<IODeviceHandle> devices = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            devices.add(new IODeviceHandle(new File("/mnt/d" + i), "."));
        }
        return devices;
    }

    private static final IFileDeviceResolver RESOLVER = new NCApplication().getFileDeviceResolver();

    @Test
    public void aPartitionIsPlacedOnItsDeviceByModulo() {
        List<IODeviceHandle> d = devices(4);
        assertSame(d.get(0), RESOLVER.resolve("storage/partition_0/Default/dv/ds/0/idx", d));
        assertSame(d.get(3), RESOLVER.resolve("storage/partition_3/Default/dv/ds/0/idx", d));
        assertSame(d.get(1), RESOLVER.resolve("storage/partition_5/Default/dv/ds/0/idx", d));
    }

    @Test
    public void theMetadataPartitionIsPlacedOnTheFirstDevice() {
        List<IODeviceHandle> d = devices(3);
        assertSame(d.get(0), RESOLVER.resolve("storage/partition_-1/Metadata/Dataset/0/Dataset", d));
    }

    /**
     * A path with no partition directory goes first. The no-WAL metadata transaction log is the case every
     * node hits: it is written there by atomic metadata statements and listed there at startup.
     */
    @Test
    public void aPathWithNoPartitionIsPlacedOnTheFirstDevice() {
        List<IODeviceHandle> d = devices(3);
        assertSame(d.get(0), RESOLVER.resolve("mtd-txn-logs/partition_-1/7.log", d));
        assertSame(d.get(0), RESOLVER.resolve("mtd-txn-logs/partition_-1", d));
        assertSame(d.get(0), RESOLVER.resolve("", d));
    }

    /**
     * An absolute path would be joined under the chosen device's mount and, reading no partition, placed on
     * the first device: a wrong file on a possibly wrong device, with no error. It is rejected instead.
     */
    @Test
    public void anAbsolutePathIsRejected() {
        List<IODeviceHandle> d = devices(3);
        String absolute = new File("/mnt/d1/storage/partition_1/Default/dv/ds/0/idx").getAbsolutePath();
        assertThrows(IllegalArgumentException.class, () -> RESOLVER.resolve(absolute, d));
    }

    /** The partition directory decides placement, not a later directory that happens to look like one. */
    @Test
    public void aCollectionNamedLikeAPartitionIsPlacedWithItsRealPartition() {
        List<IODeviceHandle> d = devices(4);
        assertSame(d.get(3), RESOLVER.resolve("storage/partition_3/Default/partition_9/0/idx", d));
    }
}
