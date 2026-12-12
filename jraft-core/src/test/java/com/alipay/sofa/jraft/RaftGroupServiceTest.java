/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.alipay.sofa.jraft;

import java.io.File;
import java.io.IOException;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import com.alipay.sofa.jraft.core.MockStateMachine;
import com.alipay.sofa.jraft.core.NodeImpl;
import com.alipay.sofa.jraft.entity.PeerId;
import com.alipay.sofa.jraft.option.NodeOptions;
import com.alipay.sofa.jraft.rpc.RaftRpcServerFactory;
import com.alipay.sofa.jraft.rpc.RpcServer;
import com.alipay.sofa.jraft.util.Endpoint;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class RaftGroupServiceTest {

    @Rule
    public final TemporaryFolder data = new TemporaryFolder();

    @Test
    public void rollsBackFailedBindAndRetriesOnTheSameAddress() throws Exception {
        final NodeManager manager = NodeManager.getInstance();
        final int initialNodeCount = NodeImpl.GLOBAL_NUM_NODES.get();
        final RaftGroupService service;
        final PeerId peer;
        try (ServerSocket occupied = new ServerSocket()) {
            occupied.setReuseAddress(false);
            occupied.bind(new InetSocketAddress(0));
            peer = new PeerId("127.0.0.1", occupied.getLocalPort());
            service = new RaftGroupService("bind-retry", peer, nodeOptions(peer));
            final IllegalStateException failure = assertThrows(IllegalStateException.class, service::start);
            Throwable cause = failure;
            while (cause.getCause() != null) {
                cause = cause.getCause();
            }
            assertTrue(cause.toString(), cause instanceof BindException);
            assertFalse(service.isStarted());
            assertNull(service.getRaftNode());
            assertNull(manager.get(service.getGroupId(), peer));
            assertFalse(manager.serverExists(peer.getEndpoint()));
            assertEquals(initialNodeCount, NodeImpl.GLOBAL_NUM_NODES.get());
        }

        service.setRpcServer(RaftRpcServerFactory.createRaftRpcServer(peer.getEndpoint()));
        try {
            final Node node = service.start();
            assertSame(node, manager.get(service.getGroupId(), peer));
        } finally {
            service.shutdown();
            service.join();
        }
        assertFalse(manager.serverExists(peer.getEndpoint()));
    }

    @Test
    public void rollsBackRejectedRpcStartupWithoutRemovingAnotherGroupsAddress() throws Exception {
        final PeerId peer = new PeerId("127.0.0.1", availablePort());
        final NodeManager manager = NodeManager.getInstance();
        final RpcServer sharedServer = mock(RpcServer.class);
        when(sharedServer.isStarted()).thenReturn(true);
        final RaftGroupService first = new RaftGroupService("shared-first", peer, nodeOptions(peer), sharedServer, true);
        final RaftGroupService second = new RaftGroupService("shared-second", peer, nodeOptions(peer), sharedServer, true);
        final RaftGroupService rejected = new RaftGroupService("shared-rejected", peer, nodeOptions(peer), sharedServer,
            true);

        try {
            first.start(false);
            final Node secondNode = second.start(false);
            assertThrows(IllegalStateException.class, rejected::start);
            assertNull(rejected.getRaftNode());
            assertNull(manager.get(rejected.getGroupId(), peer));
            assertTrue(manager.serverExists(peer.getEndpoint()));

            first.shutdown();
            first.join();
            assertTrue(manager.serverExists(peer.getEndpoint()));
            assertSame(secondNode, manager.get(second.getGroupId(), peer));
        } finally {
            first.shutdown();
            first.join();
            second.shutdown();
            second.join();
            rejected.shutdown();
            rejected.join();
        }
        verify(sharedServer, never()).shutdown();
        assertFalse(manager.serverExists(peer.getEndpoint()));
    }

    @Test
    public void rollsBackASecondNodeWithTheSameIdentity() throws Exception {
        final PeerId peer = new PeerId("127.0.0.1", availablePort());
        final NodeManager manager = NodeManager.getInstance();
        final int initialNodeCount = NodeImpl.GLOBAL_NUM_NODES.get();
        final RpcServer sharedServer = mock(RpcServer.class);
        when(sharedServer.isStarted()).thenReturn(true);
        final RaftGroupService first = new RaftGroupService("duplicate-node", peer, nodeOptions(peer), sharedServer,
            true);
        final RaftGroupService duplicate = new RaftGroupService(first.getGroupId(), peer, nodeOptions(peer),
            sharedServer, true);
        try {
            final Node existing = first.start(false);
            assertThrows(IllegalStateException.class, () -> duplicate.start(false));
            assertNull(duplicate.getRaftNode());
            assertSame(existing, manager.get(first.getGroupId(), peer));
            assertEquals(initialNodeCount + 1, NodeImpl.GLOBAL_NUM_NODES.get());
        } finally {
            duplicate.shutdown();
            duplicate.join();
            first.shutdown();
            first.join();
        }
        assertFalse(manager.serverExists(peer.getEndpoint()));
    }

    @Test
    public void releasesTheBoltListenerBeforeRestarting() throws Exception {
        final Endpoint endpoint = new Endpoint("127.0.0.1", availablePort());
        final RpcServer first = RaftRpcServerFactory.createRaftRpcServer(endpoint);
        assertTrue(first.init(null));
        first.shutdown();

        final RpcServer replacement = RaftRpcServerFactory.createRaftRpcServer(endpoint);
        assertTrue(replacement.init(null));
        try {
            assertTrue(replacement.isStarted());
        } finally {
            replacement.shutdown();
        }
    }

    private int availablePort() throws IOException {
        try (ServerSocket listener = new ServerSocket(0)) {
            return listener.getLocalPort();
        }
    }

    private NodeOptions nodeOptions(final PeerId peer) throws IOException {
        final File path = this.data.newFolder();
        final NodeOptions options = new NodeOptions();
        options.setFsm(new MockStateMachine(peer.getEndpoint()));
        options.setLogUri(new File(path, "log").getPath());
        options.setRaftMetaUri(new File(path, "meta").getPath());
        options.setSnapshotUri(new File(path, "snapshot").getPath());
        return options;
    }
}
