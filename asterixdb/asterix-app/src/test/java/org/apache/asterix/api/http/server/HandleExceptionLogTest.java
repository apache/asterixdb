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
package org.apache.asterix.api.http.server;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.exceptions.RuntimeDataException;
import org.apache.hyracks.api.application.IServiceContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.util.ExceptionUtils;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * The line a failed request logs is how its client's report is matched to the server's account of it, so each id must
 * be printed under its own name; and a client hanging up is routine, so it must not be logged as a fault.
 */
public class HandleExceptionLogTest {

    private static final String UUID = "request-uuid";
    private static final String CLIENT_CONTEXT_ID = "client-context-id";
    private static final String IDS = "uuid=" + UUID + ", clientContextID=" + CLIENT_CONTEXT_ID;

    private final Logger logger = (Logger) LogManager.getLogger(AbstractQueryApiServlet.class);
    // the interrupt check logs through its own logger, so a stack trace it adds would otherwise go unseen
    private final Logger interruptCheckLogger = (Logger) LogManager.getLogger(ExceptionUtils.class);
    private final CapturingAppender appender = new CapturingAppender();
    private QueryServiceServlet servlet;

    @Before
    public void setUp() {
        ConcurrentMap<String, Object> ctx = new ConcurrentHashMap<>();
        ctx.put(ServletConstants.SERVICE_CONTEXT_ATTR, Mockito.mock(IServiceContext.class, Mockito.RETURNS_DEEP_STUBS));
        servlet = new QueryServiceServlet(ctx, new String[] { "/test" }, Mockito.mock(IApplicationContext.class), null,
                null, null, null, null);
        appender.start();
        logger.addAppender(appender);
        interruptCheckLogger.addAppender(appender);
    }

    @After
    public void tearDown() {
        logger.removeAppender(appender);
        interruptCheckLogger.removeAppender(appender);
        appender.stop();
    }

    @Test
    public void unexpectedExceptionLogsEachIdUnderItsOwnName() {
        LogEvent event = handle(new IllegalStateException("boom"));

        Assert.assertEquals(Level.WARN, event.getLevel());
        assertIds(event);
        Assert.assertNotNull(event.getThrown());
    }

    @Test
    public void timeoutLogsEachIdUnderItsOwnName() {
        LogEvent event = handle(new RuntimeDataException(ErrorCode.REQUEST_TIMEOUT));

        Assert.assertEquals(Level.INFO, event.getLevel());
        assertIds(event);
    }

    @Test
    public void clientDisconnectIsLoggedAtInfoWithoutAStackTrace() {
        LogEvent event = handle(new InterruptedException());

        Assert.assertEquals(Level.INFO, event.getLevel());
        assertIds(event);
        Assert.assertNull(event.getThrown());
    }

    @Test
    public void wrappedInterruptIsLoggedAtInfoWithoutAStackTrace() {
        LogEvent event = handle(HyracksDataException.create(new InterruptedException()));

        Assert.assertEquals(Level.INFO, event.getLevel());
        assertIds(event);
        Assert.assertNull(event.getThrown());
    }

    private LogEvent handle(Throwable t) {
        QueryServiceRequestParameters param = new QueryServiceRequestParameters();
        param.setRequestId(UUID);
        param.setClientContextID(CLIENT_CONTEXT_ID);
        servlet.handleExecuteStatementException(t, new QueryServiceServlet.RequestExecutionState(), param, null);
        List<LogEvent> events = appender.events;
        Assert.assertEquals(String.valueOf(events), 1, events.size());
        return events.get(0);
    }

    private static void assertIds(LogEvent event) {
        String message = event.getMessage().getFormattedMessage();
        Assert.assertTrue(message, message.contains(IDS));
    }

    private static class CapturingAppender extends AbstractAppender {
        private final List<LogEvent> events = new CopyOnWriteArrayList<>();

        CapturingAppender() {
            super(HandleExceptionLogTest.class.getSimpleName(), null, null, true, Property.EMPTY_ARRAY);
        }

        @Override
        public void append(LogEvent event) {
            events.add(event.toImmutable());
        }
    }
}
