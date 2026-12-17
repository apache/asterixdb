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
package org.apache.hyracks.storage.am.lsm.common.test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hyracks.api.dataflow.value.ISerializerDeserializer;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.dataflow.common.data.marshalling.IntegerSerializerDeserializer;
import org.apache.hyracks.storage.am.common.AbstractIndexTestWorker;
import org.apache.hyracks.storage.am.common.IIndexTestWorkerFactory;
import org.apache.hyracks.storage.am.common.IndexMultiThreadTestDriver;
import org.apache.hyracks.storage.am.common.TestOperationSelector.TestOperation;
import org.apache.hyracks.storage.common.IIndex;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

public class IndexMultiThreadTestDriverTest {

    private static final int NUM_THREADS = 4;
    private static final int NUM_OPS = 400;

    private final AtomicInteger numPerformedOps = new AtomicInteger();

    @Test(timeout = 60000)
    public void runsAllOperations() throws Exception {
        run(numPerformedOps::incrementAndGet);
        Assert.assertEquals(NUM_OPS, numPerformedOps.get());
    }

    @Test(timeout = 60000)
    public void reportsAnException() {
        RuntimeException failure = new IllegalStateException("expected by this test");
        HyracksDataException reported = Assert.assertThrows(HyracksDataException.class, () -> run(() -> {
            throw failure;
        }));
        Assert.assertSame(failure, reported.getCause());
        assertOtherWorkersFinished();
    }

    @Test(timeout = 60000)
    public void reportsAnError() {
        Error failure = new AssertionError("expected by this test");
        Assert.assertSame(failure, Assert.assertThrows(AssertionError.class, () -> run(() -> {
            throw failure;
        })));
        assertOtherWorkersFinished();
    }

    private void assertOtherWorkersFinished() {
        Assert.assertEquals(NUM_OPS - NUM_OPS / NUM_THREADS, numPerformedOps.get());
    }

    private void run(Runnable firstWorkerOp) throws Exception {
        AtomicBoolean first = new AtomicBoolean(true);
        IIndexTestWorkerFactory workerFactory = (dataGen, opSelector, index, numBatches) -> {
            Runnable workerOp = first.getAndSet(false) ? firstWorkerOp : numPerformedOps::incrementAndGet;
            return new AbstractIndexTestWorker(dataGen, opSelector, index, numBatches) {
                @Override
                public void performOp(ITupleReference tuple, TestOperation op) {
                    workerOp.run();
                }
            };
        };
        new IndexMultiThreadTestDriver(Mockito.mock(IIndex.class), workerFactory,
                new ISerializerDeserializer[] { IntegerSerializerDeserializer.INSTANCE },
                new TestOperation[] { TestOperation.INSERT }, new double[] { 1.0 }).run(NUM_THREADS, 1, NUM_OPS, 5);
    }
}
