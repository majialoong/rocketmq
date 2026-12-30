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
package org.apache.rocketmq.tools.command.broker;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Options;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.remoting.RPCHook;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.body.ClusterInfo;
import org.apache.rocketmq.remoting.protocol.route.BrokerData;
import org.apache.rocketmq.tools.command.server.ServerResponseMocker;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

public class UpdateBrokerConfigSubCommandTest {
    private static final String CLUSTER = "test-cluster";
    private static final List<ServerResponseMocker> SERVERS = new ArrayList<>();
    private static String master;
    private static String slave;
    private static String previousNamesrvAddr;

    @BeforeClass
    public static void setUp() {
        master = startServer(null);
        slave = startServer(null);
        HashMap<Long, String> addresses = new HashMap<>();
        addresses.put(MixAll.MASTER_ID, master);
        addresses.put(1L, slave);
        ClusterInfo cluster = new ClusterInfo();
        cluster.setClusterAddrTable(Collections.singletonMap(CLUSTER, Collections.singleton("broker")));
        cluster.setBrokerAddrTable(Collections.singletonMap("broker", new BrokerData(CLUSTER, "broker", addresses)));
        previousNamesrvAddr = System.setProperty(MixAll.NAMESRV_ADDR_PROPERTY, startServer(cluster.encode()));
    }

    private static String startServer(byte[] response) {
        ServerResponseMocker server = ServerResponseMocker.startServer(response);
        SERVERS.add(server);
        return "127.0.0.1:" + server.listenPort();
    }

    @AfterClass
    public static void tearDown() {
        if (previousNamesrvAddr == null) {
            System.clearProperty(MixAll.NAMESRV_ADDR_PROPERTY);
        } else {
            System.setProperty(MixAll.NAMESRV_ADDR_PROPERTY, previousNamesrvAddr);
        }
        SERVERS.forEach(ServerResponseMocker::shutdown);
    }

    @Test
    public void testHelpShowsUpdateAllBrokerAsFlag() {
        UpdateBrokerConfigSubCommand command = new UpdateBrokerConfigSubCommand();
        Options options = command.buildCommandlineOptions(new Options());
        StringWriter help = new StringWriter();
        HelpFormatter formatter = new HelpFormatter();
        formatter.printHelp(new PrintWriter(help), 110, "mqadmin " + command.commandName(), null, options,
            formatter.getLeftPadding(), formatter.getDescPadding(), null, true);

        assertThat(help.toString()).contains("[-a]", "--updateAllBroker").doesNotContain("--updateAllBroker <arg>");
    }

    @Test
    public void testBrokerAddressTakesPrecedenceOverCluster() throws Exception {
        assertThat(updatedBrokers("-b", slave, "-c", CLUSTER, "-a")).containsExactly(slave);
    }

    @Test
    public void testClusterUpdatesOnlyMastersByDefault() throws Exception {
        assertThat(updatedBrokers("-c", CLUSTER)).containsExactly(master);
    }

    @Test
    public void testClusterIncludesSlavesWithUpdateAllBrokerFlag() throws Exception {
        assertThat(updatedBrokers("-c", CLUSTER, "-a")).containsExactlyInAnyOrder(master, slave);
    }

    @Test
    public void testClusterIncludesSlavesRegardlessOfLegacyUpdateAllBrokerValue() throws Exception {
        assertThat(updatedBrokers("-c", CLUSTER, "-a", "true")).containsExactlyInAnyOrder(master, slave);
        assertThat(updatedBrokers("-c", CLUSTER, "-a", "false")).containsExactlyInAnyOrder(master, slave);
    }

    @Test
    public void testUpdateAllBrokerAcceptsAttachedValues() throws Exception {
        UpdateBrokerConfigSubCommand command = new UpdateBrokerConfigSubCommand();
        Options options = command.buildCommandlineOptions(new Options());
        DefaultParser parser = new DefaultParser();
        for (String option : new String[] {"-a=true", "--updateAllBroker=true", "-atrue"}) {
            CommandLine commandLine = parser.parse(options,
                new String[] {"-c", CLUSTER, option, "-k", "fileReservedTime", "-v", "168"});
            assertThat(commandLine.getOptionValue('a')).as(option).isEqualTo("true");
            assertThat(commandLine.getArgList()).as(option).isEmpty();
        }
    }

    private List<String> updatedBrokers(String... targetArgs) throws Exception {
        UpdateBrokerConfigSubCommand command = new UpdateBrokerConfigSubCommand();
        Options options = command.buildCommandlineOptions(new Options());
        String[] args = ArrayUtils.addAll(targetArgs, "-k", "fileReservedTime", "-v", "168");
        CommandLine commandLine = new DefaultParser().parse(options, args);
        assertThat(commandLine.getArgList()).isEmpty();
        RPCHook hook = mock(RPCHook.class);
        command.execute(commandLine, options, hook);

        ArgumentCaptor<String> brokers = ArgumentCaptor.forClass(String.class);
        verify(hook, atLeastOnce()).doBeforeRequest(brokers.capture(),
            argThat(request -> request.getCode() == RequestCode.UPDATE_BROKER_CONFIG));
        return brokers.getAllValues();
    }
}
