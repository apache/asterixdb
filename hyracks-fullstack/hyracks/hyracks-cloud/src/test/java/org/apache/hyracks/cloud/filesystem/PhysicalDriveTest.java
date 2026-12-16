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
package org.apache.hyracks.cloud.filesystem;

import java.io.File;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import javax.swing.filechooser.FileSystemView;

import org.apache.hyracks.api.io.IODeviceHandle;
import org.junit.Assert;
import org.junit.Test;

public class PhysicalDriveTest {

    @Test
    public void test() {
        FileSystemView fileSystemView = FileSystemView.getFileSystemView();
        File[] roots = File.listRoots();
        File file = new File(".");

        for (File root : roots) {
            if (file.getAbsolutePath().startsWith(root.getAbsolutePath())) {
                System.err.println(root.getAbsolutePath() + " is drive: " + fileSystemView.getSystemDisplayName(root));
            }
        }
    }

    @Test
    public void capacitiesFollowAChangeToTheSettings() throws Exception {
        List<IODeviceHandle> devices = List.of(new IODeviceHandle(new File(".").getAbsoluteFile(), null));
        AtomicReference<Double> percentage = new AtomicReference<>(0.8d);
        PhysicalDrive drive = new PhysicalDrive(devices, () -> 0.5d, percentage::get, () -> 0L);
        long allocated = drive.getAllocatedCapacity();
        Assert.assertEquals(allocated / 2, drive.getPressureCapacity(), 1);

        percentage.set(0.4d);
        drive.computeAndCheckIsPressuredQuietly();
        Assert.assertEquals(allocated / 2, drive.getAllocatedCapacity(), 1);
        Assert.assertEquals(allocated / 4, drive.getPressureCapacity(), 1);
    }

    @Test
    public void eachCheckMeasuresAgainOnceTheLastMeasurementIsOverASecondOld() throws Exception {
        List<IODeviceHandle> devices = List.of(new IODeviceHandle(new File(".").getAbsoluteFile(), null));
        AtomicLong used = new AtomicLong();
        AtomicLong now = new AtomicLong();
        PhysicalDrive drive =
                new PhysicalDrive(devices, () -> 0.5d, () -> 0.8d, () -> 0L, drives -> used.get(), now::get);

        used.set(drive.getPressureCapacity() + 1);
        now.addAndGet(TimeUnit.SECONDS.toNanos(1));
        Assert.assertTrue("a measurement a second old is still recent", drive.hasSpace());
        now.incrementAndGet();
        Assert.assertFalse(drive.isUnpressured());

        used.set(0);
        now.addAndGet(TimeUnit.MILLISECONDS.toNanos(1100));
        Assert.assertTrue(drive.hasSpace());
    }
}
