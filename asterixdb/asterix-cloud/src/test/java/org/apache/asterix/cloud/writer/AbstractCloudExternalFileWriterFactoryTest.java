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
package org.apache.asterix.cloud.writer;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.asterix.cloud.CloudResettableInputStream;
import org.apache.asterix.cloud.clients.ICloudBufferedWriter;
import org.apache.asterix.cloud.clients.ICloudClient;
import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.external.util.ExternalDataConstants;
import org.apache.asterix.runtime.writer.ExternalFileWriterConfiguration;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.cloud.util.CloudRetryableRequestUtil;
import org.junit.Assert;
import org.junit.Test;

/**
 * The write-permission check writes a test file through the cloud writer, which already retries each upload. Retrying
 * the check's write or finish on top of that multiplies the attempts, and a retried finish() has already handed its
 * buffer back, so the attempt that finally succeeds uploads an empty file.
 */
public class AbstractCloudExternalFileWriterFactoryTest {

    /** Exhausts the writer's own retry budget once, so any attempt beyond it can only come from an outer retry. */
    @Test
    public void finishIsRetriedOnlyByTheWriter() {
        int budget = CloudRetryableRequestUtil.NUMBER_OF_RETRIES + 1;
        FailingUploads uploads = new FailingUploads(budget);

        Assert.assertThrows(Exception.class, () -> new TestFactory(uploads).validate(null));

        Assert.assertEquals("uploads attempted", budget, uploads.attempts);
        Assert.assertTrue("no upload may succeed with a drained buffer, got " + uploads.succeeded,
                uploads.succeeded.isEmpty());
    }

    /** Fails the first {@code failures} final uploads, then records the size of each upload that succeeds. */
    private static final class FailingUploads implements ICloudBufferedWriter {
        private final int failures;
        private final List<Integer> succeeded = new ArrayList<>();
        private int attempts;

        private FailingUploads(int failures) {
            this.failures = failures;
        }

        @Override
        public void upload(InputStream stream, int length) {
            throw new UnsupportedOperationException("the test file fits one buffer");
        }

        @Override
        public void uploadLast(InputStream stream, ByteBuffer buffer) throws HyracksDataException {
            if (++attempts <= failures) {
                throw HyracksDataException.create(new IOException("simulated upload failure"));
            }
            succeeded.add(buffer.remaining());
        }

        @Override
        public boolean isEmpty() {
            return succeeded.isEmpty();
        }

        @Override
        public void finish() {
        }

        @Override
        public void abort() {
        }
    }

    private static final class TestFactory extends AbstractCloudExternalFileWriterFactory<RuntimeException> {
        private static final long serialVersionUID = 1L;
        private final transient FailingUploads uploads;

        private TestFactory(FailingUploads uploads) {
            super(new ExternalFileWriterConfiguration(Map.of(ExternalDataConstants.CONTAINER_NAME_FIELD_NAME, "bucket"),
                    null, "static/path", true, 64));
            this.uploads = uploads;
        }

        @Override
        ICloudClient createCloudClient(IApplicationContext appCtx) {
            InvocationHandler handler = (proxy, method, args) -> switch (method.getName()) {
                case "isEmptyPrefix" -> true;
                case "exists" -> false;
                case "getWriteBufferSize" -> 64;
                case "createWriter" -> new CloudResettableInputStream(uploads,
                        (org.apache.asterix.cloud.IWriteBufferProvider) args[2]);
                case "getRetryUnlessNotFound" -> InvocationHandler.invokeDefault(proxy, method, args);
                case "getObjectNotFoundExceptionPredicate" -> (java.util.function.Predicate<Exception>) e -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            };
            return (ICloudClient) Proxy.newProxyInstance(ICloudClient.class.getClassLoader(),
                    new Class<?>[] { ICloudClient.class }, handler);
        }

        @Override
        String getAdapterName() {
            return "test";
        }

        @Override
        int getPathMaxLengthInBytes() {
            return 1024;
        }

        @Override
        Optional<RuntimeException> getSdkException(Throwable ex) {
            return Optional.empty();
        }

        @Override
        public org.apache.asterix.runtime.writer.IExternalFileWriter createWriter(
                org.apache.hyracks.api.context.IHyracksTaskContext context,
                org.apache.asterix.runtime.writer.IExternalPrinterFactory printerFactory) {
            throw new UnsupportedOperationException();
        }

        @Override
        public char getSeparator() {
            return '/';
        }
    }
}
