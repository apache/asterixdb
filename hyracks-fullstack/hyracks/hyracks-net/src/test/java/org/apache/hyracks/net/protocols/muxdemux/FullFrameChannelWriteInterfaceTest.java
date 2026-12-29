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
package org.apache.hyracks.net.protocols.muxdemux;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.hyracks.api.comm.IChannelControlBlock;
import org.apache.hyracks.api.comm.IConnectionWriterState;
import org.apache.hyracks.api.comm.MuxDemuxCommand;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

public class FullFrameChannelWriteInterfaceTest {

    private IChannelControlBlock ccb;
    private IConnectionWriterState writerState;
    private MuxDemuxCommand command;
    private FullFrameChannelWriteInterface wi;

    @Before
    public void setUp() {
        ccb = mock(IChannelControlBlock.class);
        command = new MuxDemuxCommand();
        writerState = mock(IConnectionWriterState.class);
        when(writerState.getCommand()).thenReturn(command);
        wi = new FullFrameChannelWriteInterface(ccb);
    }

    @Test
    public void errorIsSentOnAnOpenChannel() throws Exception {
        wi.getFullBufferAcceptor().error(AbstractChannelWriteInterface.REMOTE_ERROR_CODE);
        verify(ccb).markPendingWrite();
        wi.write(writerState);
        Assert.assertEquals(MuxDemuxCommand.CommandType.ERROR, command.getCommandType());
    }

    @Test
    public void errorAfterOurCloseIsSentWhileThePeerIsOpen() throws Exception {
        sendClose();
        wi.getFullBufferAcceptor().error(AbstractChannelWriteInterface.REMOTE_ERROR_CODE);
        verify(ccb).markPendingWrite();
        wi.write(writerState);
        Assert.assertEquals(MuxDemuxCommand.CommandType.ERROR, command.getCommandType());
        verify(ccb).unmarkPendingWrite();
    }

    @Test
    public void errorAfterBothSidesClosedIsDropped() throws Exception {
        sendClose();
        when(ccb.isRemotelyClosed()).thenReturn(true);
        wi.getFullBufferAcceptor().error(AbstractChannelWriteInterface.REMOTE_ERROR_CODE);
        // the slot may be another channel's by now
        verify(ccb, never()).markPendingWrite();
    }

    @Test
    public void pendingErrorIsDroppedIfThePeerClosesFirst() throws Exception {
        sendClose();
        wi.getFullBufferAcceptor().error(AbstractChannelWriteInterface.REMOTE_ERROR_CODE);
        verify(ccb).markPendingWrite();
        when(ccb.isRemotelyClosed()).thenReturn(true);
        wi.write(writerState);
        verify(writerState, never()).reset(any(), anyInt(), any());
        verify(ccb).unmarkPendingWrite();
    }

    private void sendClose() throws Exception {
        wi.getFullBufferAcceptor().close();
        wi.write(writerState);
        Assert.assertEquals(MuxDemuxCommand.CommandType.CLOSE_CHANNEL, command.getCommandType());
        clearInvocations(ccb, writerState);
    }
}
