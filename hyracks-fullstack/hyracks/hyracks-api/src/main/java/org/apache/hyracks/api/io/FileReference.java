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
package org.apache.hyracks.api.io;

import java.io.File;
import java.io.Serializable;
import java.util.Date;

/**
 * A device handle and a relative path.
 * Used to identify a file in the local Node Controller.
 * Only used for files which are stored inside an IO device.
 */
public class FileReference implements Serializable {
    private static final long serialVersionUID = 2L;
    private final File file;
    private final IODeviceHandle dev;
    private final String path;
    private long registrationTime = 0L;
    /**
     * Used to determine if holes can exist in this file
     */
    private boolean holesAllowed;
    /**
     * Set when this file was created in a workspace, to say what it holds
     */
    private WorkspaceFileKind workspaceKind;

    public FileReference(IODeviceHandle dev, String path) {
        file = new File(dev.getMount(), path);
        this.dev = dev;
        this.path = path;
        holesAllowed = false;
    }

    public File getFile() {
        return file;
    }

    public IODeviceHandle getDeviceHandle() {
        return dev;
    }

    @Override
    public String toString() {
        return file.getAbsolutePath();
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof FileReference)) {
            return false;
        }
        return file.getAbsolutePath().equals(((FileReference) o).getAbsolutePath());
    }

    @Override
    public int hashCode() {
        return file.getAbsolutePath().hashCode();
    }

    /**
     * Delete the file
     *
     * @return true if file was deleted, false, otherwise
     */
    public boolean delete() {
        return file.delete();
    }

    /**
     * @return the relative path
     */
    public String getRelativePath() {
        return path;
    }

    /**
     * @return the absolute path
     */
    public String getAbsolutePath() {
        return file.getAbsolutePath();
    }

    public FileReference getChild(String name) {
        return new FileReference(dev, getChildPath(name));
    }

    /**
     * Returns a reference on the same IO device whose relative path is this one's with {@code suffix}
     * appended directly. Unlike {@link #getChild(String)} no separator is inserted, so the result names a
     * variant of this file -- its in-memory counterpart, a companion index file -- rather than something
     * inside it.
     * <p>
     * Prefer this to rebuilding the path by hand: {@link #toString()} yields the <em>absolute</em> path, so
     * concatenating onto it and resolving the result again both loses the device this file is already on and
     * feeds an absolute path to an API that expects a relative one.
     */
    public FileReference getWithSuffix(String suffix) {
        return new FileReference(dev, path + suffix);
    }

    public String getChildPath(String name) {
        return path + File.separator + name;
    }

    public String getName() {
        return file.getName();
    }

    public void register() {
        if (registrationTime != 0) {
            throw new IllegalStateException(
                    "File " + this + " was already registered at " + new Date(registrationTime));
        }
        registrationTime = System.currentTimeMillis();
    }

    public long registrationTime() {
        return registrationTime;
    }

    public void unregister() {
        if (registrationTime == 0) {
            throw new IllegalStateException("File " + this + " wasn't registered before");
        }
        registrationTime = 0;
    }

    public boolean isCompressed() {
        return false;
    }

    public FileReference getParent() {
        int parentIndex = path.lastIndexOf(File.separatorChar);
        if (parentIndex < 0) {
            return new FileReference(dev, "");
        }
        String parentPath = path.substring(0, parentIndex);
        return new FileReference(dev, parentPath);
    }

    public boolean areHolesAllowed() {
        return holesAllowed;
    }

    /**
     * Set the file to allow holes. Once set, it cannot be changed.
     */
    public void setHolesAllowed() {
        this.holesAllowed = true;
    }

    /**
     * @return what this file holds if it was created as a workspace file, or {@code null} if it was not
     */
    public WorkspaceFileKind getWorkspaceKind() {
        return workspaceKind;
    }

    /**
     * Marks this file as a workspace file holding the given kind of data. Only the {@link IIOManager} creating the
     * workspace file should call this.
     */
    public void setWorkspaceKind(WorkspaceFileKind workspaceKind) {
        this.workspaceKind = workspaceKind;
    }
}
