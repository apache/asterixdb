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
import java.io.IOException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.DoubleSupplier;
import java.util.function.LongSupplier;
import java.util.function.ToLongFunction;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.storage.common.disk.IPhysicalDrive;
import org.apache.hyracks.util.StorageUtil;
import org.apache.hyracks.util.annotations.ThreadSafe;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

@ThreadSafe
public final class PhysicalDrive implements IPhysicalDrive {
    private static final Logger LOGGER = LogManager.getLogger();
    private static final long MAX_USED_SPACE_AGE_NANOS = TimeUnit.SECONDS.toNanos(1);
    private final List<FileStore> drivePaths;
    private final DoubleSupplier pressureThreshold;
    private final DoubleSupplier storagePercentage;
    private final LongSupplier pressureDebugSize;
    private final ToLongFunction<List<FileStore>> usedSpaceMeter;
    private final LongSupplier nanoClock;
    private final AtomicLong usedSpace;
    private final AtomicLong usedSpaceMeasuredAt = new AtomicLong();
    private volatile DiskSpace diskSpace;

    public PhysicalDrive(List<IODeviceHandle> deviceHandles, double pressureThreshold, double storagePercentage,
            long pressureDebugSize) throws HyracksDataException {
        this(deviceHandles, () -> pressureThreshold, () -> storagePercentage, () -> pressureDebugSize);
    }

    /**
     * The settings are read again each time the drive's usage is computed, and the capacities recomputed when any of
     * them has changed, so that a change applies without a restart.
     */
    public PhysicalDrive(List<IODeviceHandle> deviceHandles, DoubleSupplier pressureThreshold,
            DoubleSupplier storagePercentage, LongSupplier pressureDebugSize) throws HyracksDataException {
        this(deviceHandles, pressureThreshold, storagePercentage, pressureDebugSize, PhysicalDrive::getUsedSpace,
                System::nanoTime);
    }

    /**
     * @param usedSpaceMeter measures the space used on the given drives, in bytes
     * @param nanoClock      the time, in nanoseconds, as {@link System#nanoTime()} gives it
     */
    PhysicalDrive(List<IODeviceHandle> deviceHandles, DoubleSupplier pressureThreshold,
            DoubleSupplier storagePercentage, LongSupplier pressureDebugSize,
            ToLongFunction<List<FileStore>> usedSpaceMeter, LongSupplier nanoClock) throws HyracksDataException {
        drivePaths = getDrivePaths(deviceHandles);
        this.pressureThreshold = pressureThreshold;
        this.storagePercentage = storagePercentage;
        this.pressureDebugSize = pressureDebugSize;
        this.usedSpaceMeter = usedSpaceMeter;
        this.nanoClock = nanoClock;
        diskSpace = getPressureSize(drivePaths, pressureThreshold.getAsDouble(), storagePercentage.getAsDouble(),
                pressureDebugSize.getAsLong());
        usedSpace = new AtomicLong();
        computeAndCheckIsPressured();
    }

    private void refreshDiskSpace() {
        double threshold = pressureThreshold.getAsDouble();
        double percentage = storagePercentage.getAsDouble();
        long debugSize = pressureDebugSize.getAsLong();
        DiskSpace current = diskSpace;
        if (current.matches(threshold, percentage, debugSize)) {
            return;
        }
        try {
            diskSpace = getPressureSize(drivePaths, threshold, percentage, debugSize);
        } catch (HyracksDataException e) {
            LOGGER.warn("keeping the disk cache capacities after failing to recompute them", e);
        }
    }

    private long measureUsedSpace() {
        usedSpaceMeasuredAt.set(nanoClock.getAsLong());
        long used = usedSpaceMeter.applyAsLong(drivePaths);
        usedSpace.set(used);
        return used;
    }

    @Override
    public boolean computeAndCheckIsPressured() {
        refreshDiskSpace();
        long usedSpace = measureUsedSpace();
        long pressureCapacity = diskSpace.getPressureCapacity();
        boolean isPressured = usedSpace > pressureCapacity;

        if (usedSpace >= diskSpace.getAllocatedCapacity()) {
            LOGGER.warn(
                    "Allocated disk space has been exceeded. Used space: {}, pressureCapacity: {} (isPressured: {})",
                    StorageUtil.toHumanReadableSize(usedSpace), StorageUtil.toHumanReadableSize(pressureCapacity),
                    true);
        } else if (isPressured) {
            LOGGER.info("Used space: {}, pressureCapacity: {} (isPressured: {})",
                    StorageUtil.toHumanReadableSize(usedSpace), StorageUtil.toHumanReadableSize(pressureCapacity),
                    true);
        } else {
            LOGGER.debug("Used space: {}, pressureCapacity: {} (isPressured: {})",
                    StorageUtil.toHumanReadableSize(usedSpace), StorageUtil.toHumanReadableSize(pressureCapacity),
                    false);
        }

        return isPressured;
    }

    @Override
    public boolean computeAndCheckIsPressuredQuietly() {
        refreshDiskSpace();
        return measureUsedSpace() > diskSpace.getPressureCapacity();
    }

    @Override
    public boolean isUnpressured() {
        return getRecentUsedSpace() <= diskSpace.getPressureCapacity();
    }

    @Override
    public boolean hasSpace() {
        return getRecentUsedSpace() < diskSpace.getPressureCapacity();
    }

    /**
     * Measures the drive again when it was last measured over a second ago. The sweeper measures it only every disk
     * monitor interval, which paces the sweeps, and a burst of writes in between, such as a scan saving every page it
     * reads, can otherwise fill the disk before it is measured again.
     */
    private long getRecentUsedSpace() {
        long measuredAt = usedSpaceMeasuredAt.get();
        long now = nanoClock.getAsLong();
        // one caller measures; the others meanwhile go by the last measurement
        if (now - measuredAt > MAX_USED_SPACE_AGE_NANOS && usedSpaceMeasuredAt.compareAndSet(measuredAt, now)) {
            usedSpace.set(usedSpaceMeter.applyAsLong(drivePaths));
        }
        return usedSpace.get();
    }

    @Override
    public long getUsedSpace() {
        return usedSpace.get();
    }

    @Override
    public long getAllocatedCapacity() {
        return diskSpace.getAllocatedCapacity();
    }

    @Override
    public long getPressureCapacity() {
        return diskSpace.getPressureCapacity();
    }

    public static long getUsedSpace(List<FileStore> drivePaths) {
        long totalUsedSpace = 0;
        for (FileStore device : drivePaths) {
            try {
                totalUsedSpace += getTotalSpace(device) - getUsableSpace(device);
            } catch (HyracksDataException e) {
                LOGGER.warn("Cannot get used space", e);
            }
        }
        return totalUsedSpace;
    }

    private static DiskSpace getPressureSize(List<FileStore> drivePaths, double pressureThreshold,
            double storagePercentage, long pressureDebugSize) throws HyracksDataException {

        long totalCapacity = 0;
        long totalUsedSpace = 0;
        for (FileStore drive : drivePaths) {
            long totalSpace = getTotalSpace(drive);
            totalCapacity += totalSpace;
            totalUsedSpace += totalSpace - getUsableSpace(drive);
        }

        long allocatedCapacity = (long) (totalCapacity * storagePercentage);
        long pressureCapacity = pressureDebugSize > 0 ? totalUsedSpace + pressureDebugSize
                : (long) (allocatedCapacity * pressureThreshold);

        LOGGER.info(
                "PhysicalDrive configured with diskCapacity: {}, allocatedCapacity: {}, and pressureCapacity: {} (used space: {})",
                StorageUtil.toHumanReadableSize(totalCapacity), StorageUtil.toHumanReadableSize(allocatedCapacity),
                StorageUtil.toHumanReadableSize(pressureCapacity), StorageUtil.toHumanReadableSize(totalUsedSpace));

        return new DiskSpace(allocatedCapacity, pressureCapacity, pressureThreshold, storagePercentage,
                pressureDebugSize);
    }

    public static List<FileStore> getDrivePaths(List<IODeviceHandle> deviceHandles) throws HyracksDataException {
        Set<String> distinctDrives = new HashSet<>();
        List<FileStore> fileStores = new ArrayList<>();
        for (IODeviceHandle handle : deviceHandles) {
            FileStore fileStore = createFileStore(handle.getMount());
            String driveName = fileStore.name();
            if (!distinctDrives.contains(driveName)) {
                fileStores.add(fileStore);
                distinctDrives.add(driveName);
            }
        }
        return fileStores;
    }

    private static FileStore createFileStore(File root) throws HyracksDataException {
        try {
            return Files.getFileStore(root.toPath());
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
    }

    private static long getTotalSpace(FileStore fileStore) throws HyracksDataException {
        try {
            return fileStore.getTotalSpace();
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
    }

    private static long getUsableSpace(FileStore fileStore) throws HyracksDataException {
        try {
            return fileStore.getUsableSpace();
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
    }

    private static class DiskSpace {
        private final long allocatedCapacity;
        private final long pressureCapacity;
        // the settings the capacities were computed from
        private final double pressureThreshold;
        private final double storagePercentage;
        private final long pressureDebugSize;

        private DiskSpace(long allocatedCapacity, long pressureCapacity, double pressureThreshold,
                double storagePercentage, long pressureDebugSize) {
            this.allocatedCapacity = allocatedCapacity;
            this.pressureCapacity = pressureCapacity;
            this.pressureThreshold = pressureThreshold;
            this.storagePercentage = storagePercentage;
            this.pressureDebugSize = pressureDebugSize;
        }

        private boolean matches(double pressureThreshold, double storagePercentage, long pressureDebugSize) {
            return Double.compare(this.pressureThreshold, pressureThreshold) == 0
                    && Double.compare(this.storagePercentage, storagePercentage) == 0
                    && this.pressureDebugSize == pressureDebugSize;
        }

        public long getAllocatedCapacity() {
            return allocatedCapacity;
        }

        public long getPressureCapacity() {
            return pressureCapacity;
        }
    }
}
