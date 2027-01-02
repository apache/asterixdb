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
package org.apache.hyracks.algebricks.tests.pushruntime;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.hyracks.algebricks.runtime.base.IPushRuntime;
import org.apache.hyracks.algebricks.runtime.base.IPushRuntimeFactory;
import org.apache.hyracks.algebricks.runtime.base.IUnnestingEvaluator;
import org.apache.hyracks.algebricks.runtime.base.IUnnestingEvaluatorFactory;
import org.apache.hyracks.algebricks.runtime.operators.base.AbstractOneInputPushRuntime;
import org.apache.hyracks.algebricks.runtime.operators.meta.AlgebricksMetaOperatorDescriptor;
import org.apache.hyracks.algebricks.runtime.operators.std.EmptyTupleSourceRuntimeFactory;
import org.apache.hyracks.algebricks.runtime.operators.std.UnnestRuntimeFactory;
import org.apache.hyracks.api.context.IEvaluatorContext;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.value.ISerializerDeserializer;
import org.apache.hyracks.api.dataflow.value.RecordDescriptor;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobSpecification;
import org.apache.hyracks.api.util.ExceptionUtils;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.dataflow.common.data.accessors.IFrameTupleReference;
import org.apache.hyracks.test.support.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

/**
 * The start of a pipeline pushes its tuple through on open, and an unnest buffers what it makes of it until its frame
 * fills or it is closed. So when the rows fit in a frame everything downstream of the unnest runs from the close, and
 * a cancellation that arrives before then must stop that work rather than be put off until it is done.
 */
public class PipelineSourceCancellationTest {

    private static final int FRAME_SIZE = 32768;
    private static final int ROWS = 10;

    private final List<String> events = new ArrayList<>();
    private Runnable onLastRow = () -> {
    };
    private Runnable onNextFrame = () -> {
    };

    @After
    public void tearDown() {
        Thread.interrupted();
    }

    @Test
    public void rowsArePushedOnClose() throws Exception {
        runPipeline();
        assertEvents("open", "nextFrame", "close");
    }

    @Test
    public void cancelDuringOpenSkipsTheWorkOfClose() {
        onLastRow = Thread.currentThread()::interrupt;
        assertCancelled();
        assertEvents("open", "fail", "close");
    }

    @Test
    public void cancelDuringCloseIsSeenDownstream() {
        // the sink carries on regardless, as sleep() does, which must not turn the cancellation into a success
        onNextFrame = Thread.currentThread()::interrupt;
        assertCancelled();
        assertEvents("open", "nextFrame", "close (interrupted)");
    }

    private void assertCancelled() {
        try {
            runPipeline();
            Assert.fail("expected the cancellation to be reported");
        } catch (HyracksDataException e) {
            Assert.assertTrue("not recognized as an interrupt: " + e, ExceptionUtils.causedByInterrupt(e));
        }
    }

    private void runPipeline() throws HyracksDataException {
        RecordDescriptor noFields = new RecordDescriptor(new ISerializerDeserializer[0]);
        RecordDescriptor oneField = new RecordDescriptor(new ISerializerDeserializer[1]);
        AlgebricksMetaOperatorDescriptor source = new AlgebricksMetaOperatorDescriptor(new JobSpecification(), 0, 0,
                new IPushRuntimeFactory[] { new EmptyTupleSourceRuntimeFactory(),
                        new UnnestRuntimeFactory(0, new Rows(), new int[] { 0 }, false, null), new Sink() },
                new RecordDescriptor[] { noFields, oneField, null });
        source.createPushRuntime(TestUtils.create(FRAME_SIZE), null, 0, 1).initialize();
    }

    /**
     * Records the event, and whether it ran interrupted
     */
    private void event(String name) {
        events.add(Thread.currentThread().isInterrupted() ? name + " (interrupted)" : name);
    }

    private void assertEvents(String... expected) {
        Assert.assertEquals(Arrays.asList(expected), events);
    }

    private class Rows implements IUnnestingEvaluatorFactory {
        private static final long serialVersionUID = 1L;

        @Override
        public IUnnestingEvaluator createUnnestingEvaluator(IEvaluatorContext ctx) {
            return new IUnnestingEvaluator() {
                private int row;

                @Override
                public void init(IFrameTupleReference tuple) {
                    row = 0;
                }

                @Override
                public boolean step(IPointable result) {
                    if (row == ROWS) {
                        return false;
                    }
                    result.set(new byte[] { (byte) row }, 0, 1);
                    if (++row == ROWS) {
                        onLastRow.run();
                    }
                    return true;
                }
            };
        }
    }

    private class Sink implements IPushRuntimeFactory {
        private static final long serialVersionUID = 1L;

        @Override
        public IPushRuntime[] createPushRuntime(IHyracksTaskContext ctx) {
            return new IPushRuntime[] { new AbstractOneInputPushRuntime() {
                @Override
                public void setInputRecordDescriptor(int index, RecordDescriptor recordDescriptor) {
                    // the rows are not read
                }

                @Override
                public void open() {
                    event("open");
                }

                @Override
                public void nextFrame(ByteBuffer buffer) {
                    event("nextFrame");
                    onNextFrame.run();
                }

                @Override
                public void fail() {
                    event("fail");
                    failed = true;
                }

                @Override
                public void close() {
                    event("close");
                }

                @Override
                public void flush() {
                    // nothing is buffered
                }
            } };
        }
    }
}
