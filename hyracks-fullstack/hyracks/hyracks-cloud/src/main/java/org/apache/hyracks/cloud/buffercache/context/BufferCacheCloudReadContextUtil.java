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

import static org.apache.hyracks.storage.common.buffercache.IBufferCache.RESERVED_HEADER_BYTES;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.function.LongSupplier;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.IFileHandle;
import org.apache.hyracks.cloud.io.ICloudIOManager;
import org.apache.hyracks.storage.common.buffercache.AbstractBufferedFileIOManager.IHandleOperation;
import org.apache.hyracks.storage.common.buffercache.BufferCacheHeaderHelper;
import org.apache.hyracks.storage.common.file.BufferedFileHandle;

public class BufferCacheCloudReadContextUtil {
    private BufferCacheCloudReadContextUtil() {
    }

    public static boolean isEmpty(BufferCacheHeaderHelper header) {
        return header.isEmpty();
    }

    /**
     * @return false if the page was not saved for lack of space, leaving it a hole and {@code buffer} as it was
     */
    public static boolean persist(ICloudIOManager cloudIOManager, BufferedFileHandle fileHandle, ByteBuffer buffer,
            long offset) throws HyracksDataException {
        return writeUnlessFull(fileHandle, buffer.limit(), handle -> {
            persist(cloudIOManager, handle, buffer, offset);
            return null;
        });
    }

    /**
     * Runs a write to the local copy of a file, which only caches its cloud copy, so a write that fails for lack of
     * space must not fail the read that needed it
     *
     * @param size the number of bytes the write needs
     * @return false if the write failed for lack of space
     */
    public static boolean writeUnlessFull(BufferedFileHandle fileHandle, long size, IHandleOperation<?> write)
            throws HyracksDataException {
        try {
            fileHandle.doCacheWriteOnHandle(write);
            return true;
        } catch (HyracksDataException e) {
            if (isFull(e, () -> getUsableSpace(fileHandle), size)) {
                return false;
            }
            throw e;
        }
    }

    /**
     * The JDK reports ENOSPC and EDQUOT from a write as a plain IOException carrying the OS's message, which can be
     * translated, so such an exception is also taken for a full disk when the drive has less room left than the write
     * needed
     */
    static boolean isFull(Throwable e, LongSupplier usableSpace, long size) {
        if (isNoSpaceLeft(e)) {
            return true;
        }
        for (Throwable t = e; t != null && t != t.getCause(); t = t.getCause()) {
            if (t.getClass() == IOException.class) {
                return usableSpace.getAsLong() < size;
            }
        }
        return false;
    }

    static boolean isNoSpaceLeft(Throwable e) {
        for (Throwable t = e; t != null && t != t.getCause(); t = t.getCause()) {
            String message = t.getMessage();
            if (t instanceof IOException && message != null
                    && (message.contains("No space left on device") || message.contains("Disk quota exceeded"))) {
                return true;
            }
        }
        return false;
    }

    private static long getUsableSpace(BufferedFileHandle fileHandle) {
        try {
            return Files.getFileStore(fileHandle.getFileReference().getFile().toPath()).getUsableSpace();
        } catch (IOException e) {
            return Long.MAX_VALUE;
        }
    }

    private static void persist(ICloudIOManager cloudIOManager, IFileHandle fileHandle, ByteBuffer buffer, long offset)
            throws HyracksDataException {
        int originalLimit = buffer.limit();
        try {
            buffer.position(RESERVED_HEADER_BYTES);

            // First write the content of the page
            cloudIOManager.localWriter(fileHandle, offset + RESERVED_HEADER_BYTES, buffer);

            // If a failure happened before this position, we are sure the header still has 0 for
            // the multiplier (i.e., a hole)

            // Next, write the header. This is like a "commit" for the page
            buffer.position(0);
            buffer.limit(RESERVED_HEADER_BYTES);
            cloudIOManager.localWriter(fileHandle, offset, buffer);

            // After this point the header is written. We are sure the page is valid and has the correct multiplier
        } finally {
            // a page that could not be saved is still returned to the reader, which needs it as it was read
            buffer.position(0);
            buffer.limit(originalLimit);
        }
    }
}
