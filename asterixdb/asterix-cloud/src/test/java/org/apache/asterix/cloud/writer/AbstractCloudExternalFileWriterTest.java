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
import java.io.OutputStream;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.asterix.cloud.clients.ICloudClient;
import org.apache.asterix.cloud.clients.ICloudWriter;
import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.runtime.writer.ExternalFileWriterConfiguration;
import org.apache.asterix.runtime.writer.IExternalFileWriter;
import org.apache.asterix.runtime.writer.IExternalPrinter;
import org.apache.asterix.runtime.writer.IExternalPrinterFactory;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.IWarningCollector;
import org.apache.hyracks.data.std.api.IValueReference;
import org.apache.hyracks.data.std.util.ByteArrayAccessibleOutputStream;
import org.junit.Assert;
import org.junit.Test;

import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * A storage failure reaches the COPY TO writer already wrapped, by the retry or by the cloud writer, and must still be
 * reported as a sink error carrying the storage's own message, not as an unclassified internal error.
 */
public class AbstractCloudExternalFileWriterTest {
    private static final String DENIED = "Access Denied";

    /** A refused directory check is a client error, so it is reported without being retried. */
    @Test
    public void failedDirectoryCheckIsReportedAsSinkError() throws Exception {
        S3ExternalFileWriter writer = writer(client(true));
        writer.open();
        HyracksDataException e = Assert.assertThrows(HyracksDataException.class, () -> writer.validate("dir/"));
        assertSinkError(e);
    }

    @Test
    public void failedUploadIsReportedAsSinkError() throws Exception {
        S3ExternalFileWriter writer = writer(client(false));
        writer.open();
        Assert.assertTrue(writer.newFile("dir/", "file"));
        HyracksDataException e =
                Assert.assertThrows(HyracksDataException.class, () -> writer.write(new Value("a record")));
        assertSinkError(e);
    }

    /** Writers share their factory's client, and the last one to finish closes it. */
    @Test
    public void lastWriterToFinishClosesTheSharedClient() throws Exception {
        LendingFactory factory = new LendingFactory();
        S3ExternalFileWriter first = writer(factory.clientLender(null));
        S3ExternalFileWriter second = writer(factory.clientLender(null));
        Assert.assertEquals("a writer holds nothing until it opens", 0, factory.created.get());
        first.open();
        second.open();
        Assert.assertEquals(1, factory.created.get());

        first.close();
        Assert.assertEquals("a writer still has the client", 0, factory.closed.get());
        second.abort();
        second.close();
        Assert.assertEquals("an aborted writer gives the client back once", 1, factory.closed.get());

        S3ExternalFileWriter third = writer(factory.clientLender(null));
        third.open();
        Assert.assertEquals("a closed client is not lent again", 2, factory.created.get());
        third.close();
        Assert.assertEquals(2, factory.closed.get());
    }

    private static void assertSinkError(HyracksDataException e) {
        Assert.assertTrue("error code: " + e.getErrorCode() + " " + e.getMessage(),
                e.matches(ErrorCode.EXTERNAL_SINK_ERROR));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains(DENIED));
    }

    private static S3Exception denied() {
        return (S3Exception) S3Exception.builder().statusCode(403).message(DENIED)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDenied").errorMessage(DENIED).build())
                .build();
    }

    private static S3ExternalFileWriter writer(ICloudClient client) {
        return writer(new ICloudClientLender() {
            @Override
            public ICloudClient borrow() {
                return client;
            }

            @Override
            public void giveBack() {
            }
        });
    }

    private static S3ExternalFileWriter writer(ICloudClientLender lender) {
        return new S3ExternalFileWriter(new StreamPrinter(), lender, "bucket", true, new NoWarnings(), null);
    }

    /**
     * @param listingFails the listing is refused; otherwise the listing finds nothing and uploads fail the way the
     *            cloud writer reports them, wrapped
     */
    private static ICloudClient client(boolean listingFails) {
        ICloudWriter failingUploads = (ICloudWriter) Proxy.newProxyInstance(ICloudWriter.class.getClassLoader(),
                new Class<?>[] { ICloudWriter.class }, (proxy, method, args) -> {
                    if (method.getName().equals("write")) {
                        throw HyracksDataException.create(new IOException("upload failed", denied()));
                    }
                    return method.getReturnType() == long.class ? 0L : null;
                });
        InvocationHandler handler = (proxy, method, args) -> switch (method.getName()) {
            case "getWriteBufferSize" -> 64;
            case "isEmptyPrefix" -> {
                if (listingFails) {
                    throw denied();
                }
                yield true;
            }
            case "createWriter" -> failingUploads;
            default -> throw new UnsupportedOperationException(method.getName());
        };
        return (ICloudClient) Proxy.newProxyInstance(ICloudClient.class.getClassLoader(),
                new Class<?>[] { ICloudClient.class }, handler);
    }

    private static final class LendingFactory extends AbstractCloudExternalFileWriterFactory<RuntimeException> {
        private static final long serialVersionUID = 1L;
        private final AtomicInteger created = new AtomicInteger();
        private final AtomicInteger closed = new AtomicInteger();

        private LendingFactory() {
            super(new ExternalFileWriterConfiguration(Collections.emptyMap(), null, null, false, 64));
        }

        @Override
        ICloudClient createCloudClient(IApplicationContext appCtx) {
            created.incrementAndGet();
            return (ICloudClient) Proxy.newProxyInstance(ICloudClient.class.getClassLoader(),
                    new Class<?>[] { ICloudClient.class }, (proxy, method, args) -> switch (method.getName()) {
                        case "getWriteBufferSize" -> 64;
                        case "close" -> {
                            closed.incrementAndGet();
                            yield null;
                        }
                        default -> throw new UnsupportedOperationException(method.getName());
                    });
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
        public IExternalFileWriter createWriter(IHyracksTaskContext context, IExternalPrinterFactory printerFactory) {
            throw new UnsupportedOperationException();
        }

        @Override
        public char getSeparator() {
            return '/';
        }
    }

    private static final class NoWarnings implements IWarningCollector {
        @Override
        public void warn(org.apache.hyracks.api.exceptions.Warning warning) {
        }

        @Override
        public boolean shouldWarn() {
            return false;
        }

        @Override
        public long getTotalWarningsCount() {
            return 0;
        }
    }

    private static final class StreamPrinter implements IExternalPrinter {
        private OutputStream out;

        @Override
        public void open() {
        }

        @Override
        public void newStream(OutputStream outputStream) {
            out = outputStream;
        }

        @Override
        public void print(IValueReference value) throws HyracksDataException {
            try {
                out.write(value.getByteArray(), value.getStartOffset(), value.getLength());
            } catch (IOException e) {
                throw HyracksDataException.create(e);
            }
        }

        @Override
        public void close() {
        }
    }

    private static final class Value implements IValueReference {
        private final ByteArrayAccessibleOutputStream bytes = new ByteArrayAccessibleOutputStream();

        private Value(String content) {
            bytes.write(content.getBytes(), 0, content.length());
        }

        @Override
        public byte[] getByteArray() {
            return bytes.getByteArray();
        }

        @Override
        public int getStartOffset() {
            return 0;
        }

        @Override
        public int getLength() {
            return bytes.getLength();
        }
    }
}
