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
package org.apache.hyracks.algebricks.runtime.writers;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.api.IValueReference;
import org.apache.hyracks.dataflow.common.data.accessors.IFrameTupleReference;

/**
 * An external writer of a query (or dataset) result
 */
public interface IExternalWriter {
    /**
     * Open the writer
     */
    void open() throws HyracksDataException;

    /**
     * Initialize the writer for a new partition
     *
     * @param tuple which contains the partitioning columns
     */
    void initNewPartition(IFrameTupleReference tuple) throws HyracksDataException;

    /**
     * Write the provided value
     *
     * @param value to be written
     */
    void write(IValueReference value) throws HyracksDataException;

    /**
     * Run the abort sequence in case of a failure
     */
    void abort() throws HyracksDataException;

    /**
     * Flush the final result and close the writer
     */
    void close() throws HyracksDataException;

    /**
     * @return the bytes written to the destination so far, across every file, or 0 when the writer does not count
     *         them; exact once the writer is closed
     */
    default long getTotalBytesWritten() {
        return 0;
    }
}
