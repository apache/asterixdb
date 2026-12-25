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
package org.apache.asterix.cloud.util;

import static org.junit.Assert.assertTrue;

import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.asterix.cloud.clients.CloudFile;
import org.apache.asterix.cloud.clients.ICloudClient;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.control.nc.io.DefaultDeviceResolver;
import org.apache.hyracks.control.nc.io.IOManager;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Files are written in the cloud before locally, so the local files must be listed before the cloud ones: listed
 * after, a file written in between would be taken for one whose deletion was interrupted.
 */
public class DeleteLocalOnlyFilesTest {
    private static final String DIR = "mtd-txn-logs/partition_-1";
    private static final String FILE = DIR + "/TxnId:13.log";

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void aFileWrittenWhileTheDirIsListedIsKept() throws Exception {
        IOManager ioManager = new IOManager(Collections.singletonList(new IODeviceHandle(folder.getRoot(), "iodev")),
                new DefaultDeviceResolver(), 1, 10);
        try {
            CloudFileUtil.deleteLocalOnlyFiles(ioManager, cloudWritingAfterList(ioManager), "bucket",
                    ioManager.resolve(DIR));
            assertTrue(ioManager.resolve(FILE).getFile().exists());
        } finally {
            ioManager.close();
        }
    }

    /**
     * A cloud that refuses any call but a list, and in which {@link #FILE} is written, cloud first, as soon as it has
     * been listed
     */
    private static ICloudClient cloudWritingAfterList(IOManager ioManager) {
        Set<String> paths = new HashSet<>();
        return (ICloudClient) Proxy.newProxyInstance(ICloudClient.class.getClassLoader(),
                new Class<?>[] { ICloudClient.class }, (proxy, method, args) -> {
                    if (!method.getName().equals("listObjects")) {
                        throw new UnsupportedOperationException(method.getName());
                    }
                    Set<CloudFile> listed =
                            paths.stream().map(CloudFile::of).collect(Collectors.toCollection(HashSet::new));
                    paths.add(FILE);
                    ioManager.overwrite(ioManager.resolve(FILE), "{}".getBytes());
                    return listed;
                });
    }
}
