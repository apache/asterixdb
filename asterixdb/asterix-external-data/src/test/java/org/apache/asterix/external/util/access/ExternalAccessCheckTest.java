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
package org.apache.asterix.external.util.access;

import static org.apache.asterix.external.util.access.ExternalAccessCheck.TEST_OBJECT_PREFIX;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.external.util.ExternalDataConstants;
import org.junit.Assert;
import org.junit.Test;

public class ExternalAccessCheckTest {

    /** A refusal by the store, of the kind named. */
    private static class Refused extends RuntimeException {
        private static final long serialVersionUID = 1L;
        final boolean permission;

        Refused(String message, boolean permission) {
            super(message);
            this.permission = permission;
        }
    }

    private static class FakeStore implements IExternalStoreAccess {
        boolean anonymous;
        boolean canListContainers = true;
        Exception onListContainers;
        Exception onListOne;
        Exception onPut;
        Exception onDelete;
        final List<String> calls = new ArrayList<>();

        @Override
        public boolean isAnonymous() {
            return anonymous;
        }

        @Override
        public boolean canListContainers() {
            return canListContainers;
        }

        @Override
        public void listContainers() throws Exception {
            call("listContainers", onListContainers);
        }

        @Override
        public void listOne(String container, String prefix) throws Exception {
            call("listOne " + container + " [" + prefix + "]", onListOne);
        }

        @Override
        public void put(String container, String key, byte[] content) throws Exception {
            call("put " + container + " " + key, onPut);
        }

        @Override
        public void delete(String container, String key) throws Exception {
            call("delete " + container + " " + key, onDelete);
        }

        private void call(String call, Exception failure) throws Exception {
            calls.add(call);
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public boolean isServiceResponse(Throwable failure) {
            return failure instanceof Refused;
        }

        @Override
        public boolean isPermissionDenied(Throwable failure) {
            return failure instanceof Refused && ((Refused) failure).permission;
        }

        @Override
        public void close() {
            calls.add("close");
        }
    }

    private final FakeStore store = new FakeStore();
    private final RecordingAccessReport report = new RecordingAccessReport();

    @Test
    public void storeOnlyPassesAuthenticationWhenContainersCanBeListed() {
        ExternalAccessCheck.checkStoreOnly(store, report);
        Assert.assertEquals(List.of("authenticate:passed"), report.stages);
    }

    @Test
    public void anonymousStoreOnlyReportsConnectNotAuthenticate() {
        store.anonymous = true;
        ExternalAccessCheck.checkStoreOnly(store, report);
        Assert.assertEquals(List.of("connect:passed"), report.stages);
    }

    @Test
    public void containerScopedCredentialsAreNotAFailure() {
        store.onListContainers = new Refused("AccessDenied", true);
        ExternalAccessCheck.checkStoreOnly(store, report);
        Assert.assertEquals(List.of("authenticate:passed", "read:undetermined"), report.stages);
    }

    @Test
    public void rejectedCredentialsFailAuthentication() {
        store.onListContainers = new Refused("SignatureDoesNotMatch", false);
        ExternalAccessCheck.checkStoreOnly(store, report);
        Assert.assertEquals(List.of("authenticate:failed"), report.stages);
        Assert.assertEquals(ErrorCode.EXTERNAL_SOURCE_ERROR.intValue(), report.failures.get(0).getErrorCode());
        Assert.assertTrue(report.details.get(0), report.details.get(0).contains("SignatureDoesNotMatch"));
    }

    @Test
    public void unreachableStoreFailsConnect() {
        store.onListContainers = new IOException("connection refused");
        ExternalAccessCheck.checkStoreOnly(store, report);
        Assert.assertEquals(List.of("connect:failed"), report.stages);
    }

    @Test
    public void anonymousRefusalShowsOnlyThatTheEndpointIsThere() {
        store.anonymous = true;
        store.onListContainers = new Refused("anonymous callers may not list", false);
        ExternalAccessCheck.checkStoreOnly(store, report);
        Assert.assertEquals(List.of("connect:passed", "read:undetermined"), report.stages);
    }

    @Test
    public void storeWithoutAContainerListingIsUndetermined() {
        store.canListContainers = false;
        ExternalAccessCheck.checkStoreOnly(store, report);
        Assert.assertEquals(List.of("read:undetermined"), report.stages);
        Assert.assertTrue(store.calls.isEmpty());
    }

    @Test
    public void readListsUnderThePrefix() {
        ExternalAccessCheck.checkRead(store, "bucket", "a/b/", report);
        Assert.assertEquals(List.of("listOne bucket [a/b/]"), store.calls);
        Assert.assertEquals(List.of("read:passed"), report.stages);
    }

    @Test
    public void readWithoutAPrefixListsTheContainer() {
        ExternalAccessCheck.checkRead(store, "bucket", null, report);
        Assert.assertEquals(List.of("listOne bucket []"), store.calls);
    }

    @Test
    public void failedReadIsASourceError() {
        store.onListOne = new Refused("NoSuchBucket", false);
        ExternalAccessCheck.checkRead(store, "bucket", null, report);
        Assert.assertEquals(List.of("read:failed"), report.stages);
        Assert.assertEquals(ErrorCode.EXTERNAL_SOURCE_ERROR.intValue(), report.failures.get(0).getErrorCode());
    }

    @Test
    public void writeCreatesAndRemovesOneObjectUnderThePrefix() {
        ExternalAccessCheck.checkWrite(store, "bucket", "out", report);
        Assert.assertEquals(2, store.calls.size());
        String key = store.calls.get(0).substring("put bucket ".length());
        Assert.assertTrue(key, key.startsWith("out/" + TEST_OBJECT_PREFIX));
        Assert.assertEquals("delete bucket " + key, store.calls.get(1));
        Assert.assertEquals(List.of("write:passed"), report.stages);
    }

    @Test
    public void refusedWriteIsASinkErrorAndRemovesNothing() {
        store.onPut = new Refused("AccessDenied", true);
        ExternalAccessCheck.checkWrite(store, "bucket", null, report);
        Assert.assertEquals(1, store.calls.size());
        Assert.assertEquals(List.of("write:failed"), report.stages);
        Assert.assertEquals(ErrorCode.EXTERNAL_SINK_ERROR.intValue(), report.failures.get(0).getErrorCode());
    }

    @Test
    public void objectThatCouldNotBeRemovedIsNamed() {
        store.onDelete = new Refused("AccessDenied", true);
        ExternalAccessCheck.checkWrite(store, "bucket", "out/", report);
        String key = store.calls.get(0).substring("put bucket ".length());
        Assert.assertEquals(List.of("write:failed"), report.stages);
        Assert.assertTrue(report.details.get(0), report.details.get(0).contains("bucket/" + key));
    }

    @Test
    public void testObjectKeyStaysInsideThePrefix() {
        Assert.assertTrue(ExternalAccessCheck.testObjectKey(null).startsWith(TEST_OBJECT_PREFIX));
        Assert.assertTrue(ExternalAccessCheck.testObjectKey("").startsWith(TEST_OBJECT_PREFIX));
        Assert.assertTrue(ExternalAccessCheck.testObjectKey("a").startsWith("a/" + TEST_OBJECT_PREFIX));
        Assert.assertTrue(ExternalAccessCheck.testObjectKey("a/").startsWith("a/" + TEST_OBJECT_PREFIX));
    }

    @Test
    public void writeWithoutAContainerIsRefused() {
        try {
            ExternalAccessCheck.check(null, Map.of(ExternalDataConstants.KEY_EXTERNAL_SOURCE_TYPE, "s3"), null, "a",
                    true, report);
            Assert.fail("expected a required-parameter error");
        } catch (CompilationException e) {
            Assert.assertEquals(ErrorCode.PARAMETERS_REQUIRED.intValue(), e.getErrorCode());
        }
        Assert.assertTrue(report.stages.isEmpty());
    }

    @Test
    public void unknownStoreTypeIsRefused() {
        try {
            ExternalAccessCheck.check(null, Map.of(ExternalDataConstants.KEY_EXTERNAL_SOURCE_TYPE, "hdfs"), null, null,
                    false, report);
            Assert.fail("expected an unknown-adapter error");
        } catch (CompilationException e) {
            Assert.assertEquals(ErrorCode.UNKNOWN_ADAPTER.intValue(), e.getErrorCode());
        }
    }
}
