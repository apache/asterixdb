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
package org.apache.hyracks.tests.util;

import org.apache.hyracks.api.context.IHyracksJobletContext;
import org.apache.hyracks.api.job.IJobletEventListener;
import org.apache.hyracks.api.job.IJobletEventListenerFactory;
import org.apache.hyracks.api.job.JobParameterByteStore;
import org.apache.hyracks.api.job.JobStatus;

/**
 * Fails the creation of the joblet on one node by throwing from {@link #createListener}, which the joblet calls
 * while it is being constructed.
 */
public class FailOnJobletCreationListenerFactory implements IJobletEventListenerFactory {
    private static final long serialVersionUID = 1L;
    public static final String ERROR_MESSAGE = "Joblet creation failure injected by test";
    private final String failingNodeId;

    public FailOnJobletCreationListenerFactory(String failingNodeId) {
        this.failingNodeId = failingNodeId;
    }

    @Override
    public IJobletEventListener createListener(IHyracksJobletContext ctx) {
        if (failingNodeId.equals(ctx.getServiceContext().getNodeId())) {
            throw new IllegalStateException(ERROR_MESSAGE + " on " + failingNodeId);
        }
        return new IJobletEventListener() {
            @Override
            public void jobletStart() {
                // no-op
            }

            @Override
            public void jobletFinish(JobStatus status) {
                // no-op
            }
        };
    }

    @Override
    public IJobletEventListenerFactory copyFactory() {
        return new FailOnJobletCreationListenerFactory(failingNodeId);
    }

    @Override
    public void updateListenerJobParameters(JobParameterByteStore jobParameterByteStore) {
        // no-op
    }
}
