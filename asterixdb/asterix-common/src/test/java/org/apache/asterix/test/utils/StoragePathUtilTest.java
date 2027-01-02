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
package org.apache.asterix.test.utils;

import static org.apache.asterix.common.utils.StorageConstants.INVALID_PARTITION_ID;
import static org.apache.asterix.common.utils.StorageConstants.METADATA_PARTITION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.io.File;

import org.apache.asterix.common.utils.StoragePathUtil;
import org.junit.Test;

/**
 * Covers {@link StoragePathUtil#getPartitionNumFromRelativePath}, whose result decides which IO device a file
 * is placed on and, at two call sites, whether an on-disk directory is deleted.
 */
public class StoragePathUtilTest {

    @Test
    public void partitionNumberIsReadFromAPartitionPath() {
        assertEquals(3, StoragePathUtil.getPartitionNumFromRelativePath("storage/partition_3/Default/dv/Idx/0/Idx"));
    }

    @Test
    public void partitionNumberIsReadWhenThePathIsJustThePartitionDir() {
        assertEquals(7, StoragePathUtil.getPartitionNumFromRelativePath("storage/partition_7"));
    }

    @Test
    public void multiDigitPartitionNumberIsReadWhole() {
        assertEquals(42, StoragePathUtil.getPartitionNumFromRelativePath("storage/partition_42/Default/dv/Idx/0/Idx"));
    }

    /** The metadata partition is -1, so its directory is literally {@code storage/partition_-1}. */
    @Test
    public void metadataPartitionIsNegativeOne() {
        assertEquals(METADATA_PARTITION,
                StoragePathUtil.getPartitionNumFromRelativePath("storage/partition_-1/Metadata/Dataset/0/Dataset"));
    }

    /**
     * A collection may legitimately be named {@code partition_9}. Only the directory directly beneath the
     * storage root is the partition, so the last occurrence in the string is the wrong one to read.
     */
    @Test
    public void aCollectionNamedLikeAPartitionIsNotThePartition() {
        assertEquals(3,
                StoragePathUtil.getPartitionNumFromRelativePath("storage/partition_3/Default/partition_9/0/Idx"));
    }

    /**
     * An absolute path is rejected rather than parsed. The mount is operator-chosen, so it can contain
     * anything -- and a mount that happens to contain its own {@code storage/partition_<n>} pair would
     * otherwise be read as the partition, which is the case that defeats searching the string.
     */
    @Test
    public void anAbsolutePathHasNoPartition() {
        assertEquals(INVALID_PARTITION_ID,
                StoragePathUtil.getPartitionNumFromRelativePath("/mnt/d0/storage/partition_3/Default/dv/Idx/0/Idx"));
    }

    @Test
    public void anAbsolutePathWhoseMountLooksLikeAPartitionHasNoPartition() {
        assertEquals(INVALID_PARTITION_ID, StoragePathUtil
                .getPartitionNumFromRelativePath("/mnt/storage/partition_9/storage/partition_3/Default/dv"));
    }

    /** A UDF library path: it has a storage segment, but no partition directory under it. */
    @Test
    public void libraryPathHasNoPartition() {
        assertEquals(INVALID_PARTITION_ID,
                StoragePathUtil.getPartitionNumFromRelativePath("applications/library/storage/Default/dv/mylib"));
    }

    @Test
    public void storagePathWithoutAPartitionDirHasNoPartition() {
        assertEquals(INVALID_PARTITION_ID,
                StoragePathUtil.getPartitionNumFromRelativePath("storage/Default/dv/mylib/desc.json"));
    }

    /** {@code StorageConstants.GLOBAL_TXN_DIR_NAME} is the empty string, and it is resolved as a path. */
    @Test
    public void emptyPathHasNoPartition() {
        assertEquals(INVALID_PARTITION_ID, StoragePathUtil.getPartitionNumFromRelativePath(""));
    }

    @Test
    public void shortPathWithoutAPartitionDirHasNoPartition() {
        assertEquals(INVALID_PARTITION_ID, StoragePathUtil.getPartitionNumFromRelativePath("applications"));
    }

    /** A directory that merely starts with the prefix is not a partition directory. */
    @Test
    public void nonNumericPartitionDirHasNoPartition() {
        assertEquals(INVALID_PARTITION_ID,
                StoragePathUtil.getPartitionNumFromRelativePath("storage/partition_abc/Default/dv"));
    }

    @Test
    public void invalidPartitionIdIsDistinctFromTheMetadataPartition() {
        assertEquals(true, INVALID_PARTITION_ID != METADATA_PARTITION);
    }

    /**
     * The parser's whole job is to invert {@link StoragePathUtil#prepareStoragePartitionPath}. Every id the
     * code can build a directory for must read back as itself, both for the partition directory alone and
     * for a file deep inside it -- including the negative metadata partition, zero, and the largest id.
     */
    @Test
    public void everyPartitionDirectoryTheCodeBuildsReadsBackAsItsOwnId() {
        int[] ids = { METADATA_PARTITION, 0, 1, 2, 9, 10, 11, 99, 100, 1000, Integer.MAX_VALUE };
        for (int id : ids) {
            String dir = StoragePathUtil.prepareStoragePartitionPath(id);
            assertEquals(dir, id, StoragePathUtil.getPartitionNumFromRelativePath(dir));
            String file = dir + File.separator + "Default" + File.separator + "dv" + File.separator + "0"
                    + File.separator + "idx";
            assertEquals(file, id, StoragePathUtil.getPartitionNumFromRelativePath(file));
        }
    }

    /** A dataverse, not only a collection, may be named like a partition directory. */
    @Test
    public void aDataverseNamedLikeAPartitionIsNotThePartition() {
        assertEquals(3, StoragePathUtil.getPartitionNumFromRelativePath("storage/partition_3/partition_5/ds/0/idx"));
    }

    @Test
    public void aTrailingSeparatorIsIgnored() {
        assertEquals(3, StoragePathUtil.getPartitionNumFromRelativePath("storage/partition_3/"));
    }

    @Test
    public void aPartitionDirWithNoNumberHasNoPartition() {
        assertEquals(INVALID_PARTITION_ID, StoragePathUtil.getPartitionNumFromRelativePath("storage/partition_"));
    }

    /** A number past {@code Integer.MAX_VALUE} cannot be a partition the code built, so it is not one. */
    @Test
    public void aPartitionNumberThatOverflowsAnIntHasNoPartition() {
        assertEquals(INVALID_PARTITION_ID,
                StoragePathUtil.getPartitionNumFromRelativePath("storage/partition_99999999999/Default"));
    }

    /** The storage root must be a whole path component, not the prefix of a longer directory name. */
    @Test
    public void aDirectoryWhoseNameMerelyStartsWithStorageIsNotTheStorageRoot() {
        assertEquals(INVALID_PARTITION_ID,
                StoragePathUtil.getPartitionNumFromRelativePath("storage2partition_3/Default/dv"));
        assertEquals(INVALID_PARTITION_ID,
                StoragePathUtil.getPartitionNumFromRelativePath("storagebackup/partition_3/Default/dv"));
    }

    @Test
    public void theStorageRootAloneHasNoPartition() {
        assertEquals(INVALID_PARTITION_ID, StoragePathUtil.getPartitionNumFromRelativePath("storage"));
        assertEquals(INVALID_PARTITION_ID, StoragePathUtil.getPartitionNumFromRelativePath("storage/"));
    }

    /**
     * A forward slash is a separator on every platform, and so is the platform's own separator. A backslash is
     * therefore a separator only where it is the platform's, and elsewhere is an ordinary name character.
     */
    @Test
    public void separatorsAreTheForwardSlashAndThePlatformSeparator() {
        assertEquals(3, StoragePathUtil.getPartitionNumFromRelativePath("storage/partition_3/Default"));
        assertEquals(3, StoragePathUtil.getPartitionNumFromRelativePath(
                "storage" + File.separatorChar + "partition_3" + File.separatorChar + "Default"));
        int expected = File.separatorChar == '\\' ? 3 : INVALID_PARTITION_ID;
        assertEquals(expected, StoragePathUtil.getPartitionNumFromRelativePath("storage\\partition_3\\Default"));
    }

    @Test
    public void requirePartitionNumReturnsAValidPartition() {
        assertEquals(3, StoragePathUtil.requirePartitionNum("storage/partition_3/Default/dv/ds/0/idx"));
        assertEquals(METADATA_PARTITION, StoragePathUtil.requirePartitionNum("storage/partition_-1/Metadata"));
    }

    /** Every input that reads as {@code INVALID_PARTITION_ID} is rejected rather than handed back. */
    @Test
    public void requirePartitionNumRejectsAPathWithNoPartition() {
        for (String path : new String[] { "", "storage", "storage/partition_x/Default", "mtd-txn-logs/partition_-1",
                new File("/mnt/d0/storage/partition_3/Default").getAbsolutePath() }) {
            assertThrows(path, IllegalArgumentException.class, () -> StoragePathUtil.requirePartitionNum(path));
        }
    }
}
