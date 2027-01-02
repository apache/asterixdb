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
package org.apache.asterix.cloud.clients;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import org.apache.commons.io.FileUtils;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Where one download attempt writes its files until they are complete. A file reaches its destination only by an atomic
 * move of the finished copy, so a destination never holds part of a download, however the download ends: failed,
 * interrupted, or cut short by the process being killed. The size of a file is no substitute for that: a client that
 * writes a file's blocks out of order can leave one that is full length with a hole in it.
 * <p>
 * Every attempt has a directory of its own on each IO device (a move is atomic only within a file system), which
 * {@link #close()} deletes. A download that outlives its attempt therefore writes where nothing reads, and cannot
 * touch the files of a later one. What a killed process leaves is deleted by {@link #deleteLeftovers} at bootstrap.
 * <p>
 * Only the thread running the attempt may use it.
 */
public final class DownloadStaging implements AutoCloseable {
    private static final Logger LOGGER = LogManager.getLogger();
    static final String STAGING_DIR_NAME = ".downloads";

    private final String attemptDir = UUID.randomUUID().toString();
    private final Map<IODeviceHandle, Path> roots = new HashMap<>();

    /**
     * @return this attempt's directory on the device; a file is staged in it at its device-relative path
     */
    public Path getRoot(IODeviceHandle device) {
        return roots.computeIfAbsent(device, d -> stagingDir(d).resolve(attemptDir));
    }

    /**
     * @return where to download the file to
     */
    public Path getPath(FileReference destination) {
        return getRoot(destination.getDeviceHandle()).resolve(destination.getRelativePath());
    }

    /**
     * Creates the directories the files are staged in and those of their destinations, for an attempt to call before
     * it starts any download, so that a local failure starts none.
     *
     * @throws IOException if a directory could not be created
     */
    public void createDirectories(Collection<FileReference> destinations) throws IOException {
        for (FileReference destination : destinations) {
            FileUtils.createParentDirectories(destination.getFile());
            FileUtils.createParentDirectories(getPath(destination).toFile());
        }
    }

    /**
     * Moves a file whose download has completed to its destination, replacing any file there.
     *
     * @throws IOException if the file could not be moved, in which case the destination is as it was
     */
    public void publish(FileReference destination) throws IOException {
        FileUtils.createParentDirectories(destination.getFile());
        Files.move(getPath(destination), destination.getFile().toPath(), StandardCopyOption.ATOMIC_MOVE);
    }

    /**
     * @return the destinations of all the files staged so far, whether or not their downloads have completed
     */
    public List<FileReference> getStagedFiles() throws IOException {
        List<FileReference> files = new ArrayList<>();
        for (Map.Entry<IODeviceHandle, Path> root : roots.entrySet()) {
            if (Files.exists(root.getValue())) {
                try (Stream<Path> paths = Files.walk(root.getValue())) {
                    paths.filter(Files::isRegularFile).forEach(path -> files.add(getDestination(root.getKey(), path)));
                }
            }
        }
        return files;
    }

    /**
     * @return the destination of the file staged at the path, on the device
     */
    public FileReference getDestination(IODeviceHandle device, Path stagedPath) {
        return new FileReference(device, getRoot(device).relativize(stagedPath).toString());
    }

    @Override
    public void close() {
        roots.values().forEach(DownloadStaging::delete);
    }

    /**
     * Deletes what the downloads of a killed process left on the devices.
     */
    public static void deleteLeftovers(Collection<IODeviceHandle> devices) {
        devices.forEach(device -> delete(stagingDir(device)));
    }

    private static Path stagingDir(IODeviceHandle device) {
        return new File(device.getMount(), STAGING_DIR_NAME).toPath();
    }

    private static void delete(Path dir) {
        try {
            if (Files.exists(dir)) {
                FileUtils.deleteDirectory(dir.toFile());
            }
        } catch (IOException e) {
            // nothing reads what is left, and the next bootstrap tries again
            LOGGER.warn("Failed to delete the download staging directory {}", dir, e);
        }
    }
}
