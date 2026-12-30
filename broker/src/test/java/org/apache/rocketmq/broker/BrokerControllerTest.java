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

package org.apache.rocketmq.broker;

import io.netty.channel.ChannelHandlerContext;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.apache.rocketmq.broker.processor.AdminBrokerProcessor;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.UtilAll;
import org.apache.rocketmq.common.future.FutureTaskExt;
import org.apache.rocketmq.remoting.RPCHook;
import org.apache.rocketmq.remoting.RemotingServer;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyRemotingAbstract;
import org.apache.rocketmq.remoting.netty.NettyRemotingServer;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.remoting.netty.RequestTask;
import org.apache.rocketmq.remoting.pipeline.RequestPipeline;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.apache.rocketmq.auth.config.AuthConfig;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

public class BrokerControllerTest {

    private MessageStoreConfig messageStoreConfig;

    private BrokerConfig brokerConfig;

    private NettyServerConfig nettyServerConfig;


    @Before
    public void setUp() {
        messageStoreConfig = new MessageStoreConfig();
        String storePathRootDir = System.getProperty("java.io.tmpdir") + File.separator + "store-"
                + UUID.randomUUID().toString();
        messageStoreConfig.setStorePathRootDir(storePathRootDir);

        brokerConfig = new BrokerConfig();

        nettyServerConfig = new NettyServerConfig();
        nettyServerConfig.setListenPort(0);

    }

    @Test
    public void testSwitchConfigPersistenceOnline() throws Exception {
        String path = new File(messageStoreConfig.getStorePathRootDir(), "broker.conf").getPath();
        String original = "# Storage\nfileReservedTime = 72\n";
        MixAll.string2File(original, path);
        brokerConfig.setBrokerConfigPath(path);
        assertThat(brokerConfig.isPersistConfigIncrementally()).isFalse();
        BrokerController controller = new BrokerController(brokerConfig, nettyServerConfig,
            new NettyClientConfig(), messageStoreConfig);
        AdminBrokerProcessor processor = new AdminBrokerProcessor(controller);

        updateBrokerConfig(processor, "persistConfigIncrementally=true\nfileReservedTime=96");
        assertThat(MixAll.file2String(path)).isEqualTo("# Storage\nfileReservedTime = 96\npersistConfigIncrementally=true\n");
        assertThat(MixAll.file2String(path + ".bak")).isEqualTo(original);
        assertThat(controller.getConfiguration().getAllConfigsSnapshot()).containsKey("brokerPermission");

        updateBrokerConfig(processor, "haMasterAddress=127.0.0.1:10912\ntimerPrecisionMs=350");
        String incremental = MixAll.file2String(path);
        assertThat(incremental).endsWith("haMasterAddress=127.0.0.1:10912\ntimerPrecisionMs=200\n");
        assertThat(messageStoreConfig.getTimerPrecisionMs()).isEqualTo(200);

        BrokerStartup.SystemConfigFileHelper loader = new BrokerStartup.SystemConfigFileHelper();
        loader.setFile(path);
        BrokerConfig reloaded = new BrokerConfig();
        MixAll.properties2Object(loader.loadConfig(), reloaded);
        assertThat(reloaded.isPersistConfigIncrementally()).isTrue();

        updateBrokerConfig(processor, "persistConfigIncrementally=false");
        assertThat(MixAll.file2String(path)).isEqualTo(controller.getConfiguration().getAllConfigsFormatString());
        assertThat(MixAll.file2String(path + ".bak")).isEqualTo(incremental);
    }

    private void updateBrokerConfig(AdminBrokerProcessor processor, String changes) throws Exception {
        RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.UPDATE_BROKER_CONFIG, null);
        request.setBody(changes.getBytes(StandardCharsets.UTF_8));
        RemotingCommand response = processor.processRequest(mock(ChannelHandlerContext.class), request);
        assertThat(response.getCode()).isEqualTo(ResponseCode.SUCCESS);
    }

    @Test
    public void testBrokerRestart() throws Exception {
        BrokerController brokerController = new BrokerController(brokerConfig, nettyServerConfig, new NettyClientConfig(), messageStoreConfig);
        assertThat(brokerController.initialize()).isTrue();
        brokerController.start();
        brokerController.shutdown();
    }

    @Test
    public void testBrokerMetricsManagerInitialization() throws Exception {
        BrokerController brokerController = new BrokerController(brokerConfig, nettyServerConfig, new NettyClientConfig(), messageStoreConfig);
        assertThat(brokerController.initialize()).isTrue();
        // Verify that brokerMetricsManager is properly initialized and not null
        assertThat(brokerController.getBrokerMetricsManager()).isNotNull();
        brokerController.shutdown();
    }

    @After
    public void destroy() {
        UtilAll.deleteFile(new File(messageStoreConfig.getStorePathRootDir()));
    }

    @Test
    public void testHeadSlowTimeMills() throws Exception {
        BrokerController brokerController = new BrokerController(brokerConfig, nettyServerConfig, new NettyClientConfig(), messageStoreConfig);
        brokerController.initialize();
        BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>();

        //create task is not instance of FutureTaskExt;
        Runnable runnable = new Runnable() {
            @Override
            public void run() {

            }
        };

        RequestTask requestTask = new RequestTask(runnable, null, null);
        // the requestTask is not the head of queue;
        queue.add(new FutureTaskExt<>(requestTask, null));

        long headSlowTimeMills = 100;
        TimeUnit.MILLISECONDS.sleep(headSlowTimeMills);
        assertThat(brokerController.headSlowTimeMills(queue)).isGreaterThanOrEqualTo(headSlowTimeMills);
    }

    @Test
    public void testCustomRemotingServer() throws CloneNotSupportedException {
        final RemotingServer mockRemotingServer = new NettyRemotingServer(nettyServerConfig);
        final String mockRemotingServerName = "MOCK_REMOTING_SERVER";

        BrokerController brokerController = new BrokerController(brokerConfig, nettyServerConfig, new NettyClientConfig(), messageStoreConfig);
        brokerController.setRemotingServerByName(mockRemotingServerName, mockRemotingServer);
        brokerController.initializeRemotingServer();

        final RPCHook rpcHook = new RPCHook() {
            @Override
            public void doBeforeRequest(String remoteAddr, RemotingCommand request) {

            }

            @Override
            public void doAfterResponse(String remoteAddr, RemotingCommand request, RemotingCommand response) {

            }
        };
        brokerController.registerServerRPCHook(rpcHook);

        // setRequestPipelineTest
        final RequestPipeline requestPipeline = (ctx, request) -> {

        };
        brokerController.setRequestPipeline(requestPipeline);

        NettyRemotingAbstract tcpRemotingServer = (NettyRemotingAbstract) brokerController.getRemotingServer();
        Assert.assertTrue(tcpRemotingServer.getRPCHook().contains(rpcHook));

        NettyRemotingAbstract fastRemotingServer = (NettyRemotingAbstract) brokerController.getFastRemotingServer();
        Assert.assertTrue(fastRemotingServer.getRPCHook().contains(rpcHook));

        NettyRemotingAbstract mockRemotingServer1 = (NettyRemotingAbstract) brokerController.getRemotingServerByName(mockRemotingServerName);
        Assert.assertTrue(mockRemotingServer1.getRPCHook().contains(rpcHook));
        Assert.assertSame(mockRemotingServer, mockRemotingServer1);
    }

    @Test
    public void testConfigContextMethods() throws Exception {
        // Test ConfigContext setter and getter methods
        BrokerController brokerController = new BrokerController(brokerConfig, nettyServerConfig, new NettyClientConfig(), messageStoreConfig);
        
        // Initially, ConfigContext should be null
        assertThat(brokerController.getConfigContext()).isNull();
        
        // Create a test ConfigContext
        ConfigContext configContext = new ConfigContext.Builder()
            .brokerConfig(brokerConfig)
            .messageStoreConfig(messageStoreConfig)
            .nettyServerConfig(nettyServerConfig)
            .nettyClientConfig(new NettyClientConfig())
            .authConfig(new AuthConfig())
            .build();
        
        // Set the ConfigContext
        brokerController.setConfigContext(configContext);
        
        // Verify it was set correctly
        assertThat(brokerController.getConfigContext()).isNotNull();
        assertThat(brokerController.getConfigContext()).isSameAs(configContext);
        assertThat(brokerController.getConfigContext().getBrokerConfig()).isSameAs(brokerConfig);
        assertThat(brokerController.getConfigContext().getMessageStoreConfig()).isSameAs(messageStoreConfig);
        assertThat(brokerController.getConfigContext().getNettyServerConfig()).isSameAs(nettyServerConfig);
        
        // Test setting null ConfigContext
        brokerController.setConfigContext(null);
        assertThat(brokerController.getConfigContext()).isNull();
    }
}
