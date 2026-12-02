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

import java.nio.ByteBuffer;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.IFileHandle;
import org.apache.hyracks.control.nc.io.IOManager;
import org.apache.hyracks.storage.am.common.freepage.AppendOnlyLinkedMetadataPageManager;
import org.apache.hyracks.storage.common.buffercache.context.IBufferCacheWriteContext;
import org.apache.hyracks.storage.common.buffercache.context.write.DefaultBufferCacheWriteContext;
import org.apache.hyracks.storage.common.disk.IPhysicalDrive;
import org.apache.hyracks.util.annotations.ThreadSafe;

/**
 * Writes a merge's output pages to the local drive, as well as to cloud storage, while the drive is not pressured, and
 * to cloud storage only once it is. The sweeper cannot free a merge's output while the merge writes it, so a large
 * merge would otherwise fill the disk. A page written to cloud storage only is a hole in the local file, read from
 * cloud storage when it is first needed. The drive is checked for every page, so a merge running near the pressure
 * threshold can alternate between the two and leave holes scattered through its output, which is harmless.
 * <p>
 * The caller must write the file's last page locally: a hole past the local end of the file is not recognised as one,
 * and reading it silently returns whatever the page's buffer held before. A B-tree's metadata pages, which
 * {@link AppendOnlyLinkedMetadataPageManager} writes last and always locally, take care of that, and a cloud IO
 * manager refuses to finish uploading a file whose local copy ends before its cloud copy.
 * <p>
 * A large page reaches this context whole, in one write, when its extra pages follow it in an uncompressed file;
 * otherwise only its first page does, and its extra pages are always written locally. Either way, its extra pages
 * are written locally whenever its first page is, as a read takes them from the local file whenever the first page
 * is there.
 * <p>
 * This keeps only B-tree merges from filling the disk. Other writes still can: row flushes do not check for pressure,
 * columnar flushes and merges check it once per column, and metadata pages, bloom filters and look-aside files are
 * always written locally.
 */
@ThreadSafe
final class SpaceAwareMergeWriteContext implements IBufferCacheWriteContext {
    private final IPhysicalDrive drive;

    SpaceAwareMergeWriteContext(IPhysicalDrive drive) {
        this.drive = drive;
    }

    @Override
    public int write(IOManager ioManager, IFileHandle handle, long offset, ByteBuffer data)
            throws HyracksDataException {
        return current().write(ioManager, handle, offset, data);
    }

    @Override
    public long write(IOManager ioManager, IFileHandle handle, long offset, ByteBuffer[] data)
            throws HyracksDataException {
        return current().write(ioManager, handle, offset, data);
    }

    private IBufferCacheWriteContext current() {
        return drive.hasSpace() ? DefaultBufferCacheWriteContext.INSTANCE : DefaultCloudOnlyWriteContext.INSTANCE;
    }
}
