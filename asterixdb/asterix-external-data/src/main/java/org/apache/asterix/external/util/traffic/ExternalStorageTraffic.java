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
package org.apache.asterix.external.util.traffic;

import java.util.function.ToLongFunction;

import org.apache.asterix.common.storage.ObjectStoreTraffic;
import org.apache.hadoop.fs.FileSystem;

/**
 * Bytes exchanged with the stores that external collections read and COPY TO writes: the object stores reached
 * through the cloud SDK clients, plus every non-local Hadoop file system (s3a, gs, abfs, hdfs, ...), through which
 * the Parquet, Avro, Delta and HDFS readers go.
 */
public final class ExternalStorageTraffic {
    private static final String LOCAL_SCHEME = "file";

    private ExternalStorageTraffic() {
    }

    public static long bytesSent() {
        return ObjectStoreTraffic.EXTERNAL_STORAGE.getBytesSent() + hadoopTotal(FileSystem.Statistics::getBytesWritten);
    }

    public static long bytesReceived() {
        return ObjectStoreTraffic.EXTERNAL_STORAGE.getBytesReceived()
                + hadoopTotal(FileSystem.Statistics::getBytesRead);
    }

    /**
     * Sums a statistic over the per-scheme {@link FileSystem.Statistics}, which every file system updates; the newer
     * global storage statistics are keyed differently by each file system, s3a among them.
     */
    @SuppressWarnings("deprecation")
    private static long hadoopTotal(ToLongFunction<FileSystem.Statistics> statistic) {
        long total = 0;
        for (FileSystem.Statistics statistics : FileSystem.getAllStatistics()) {
            if (!LOCAL_SCHEME.equals(statistics.getScheme())) {
                total += statistic.applyAsLong(statistics);
            }
        }
        return total;
    }
}
