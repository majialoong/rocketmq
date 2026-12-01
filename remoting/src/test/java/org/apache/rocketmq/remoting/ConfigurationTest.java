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
package org.apache.rocketmq.remoting;

import java.io.File;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.mockito.Mockito.mock;

public class ConfigurationTest {

    @Rule
    public TemporaryFolder tempFolder = new TemporaryFolder();

    @Test
    public void testGetAllConfigsSnapshotRefreshesAndCopiesProperties() {
        TestConfig testConfig = new TestConfig();
        Configuration configuration = new Configuration(mock(Logger.class), testConfig);
        testConfig.customPath = "C:\\rocketmq\\store";

        Properties snapshot = configuration.getAllConfigsSnapshot();

        assertEquals("C:\\rocketmq\\store", snapshot.getProperty("customPath"));
        assertNotSame(configuration.getAllConfigs(), snapshot);
        snapshot.remove("customPath");
        assertEquals("C:\\rocketmq\\store", configuration.getAllConfigs().getProperty("customPath"));
    }

    @Test
    public void testIncrementalPersistKeepsCommentsAndOrder() throws Exception {
        File file = tempFolder.newFile("broker.conf");
        MixAll.string2File("# cluster\nbrokerClusterName=DefaultCluster\n! name\nbrokerName = broker-a\n\nflushDiskType:ASYNC_FLUSH\n",
            file.getPath());
        UpdatableConfig config = new UpdatableConfig();
        Configuration configuration = new Configuration(mock(Logger.class), file.getPath(), config);
        configuration.setIncrementalPersist(() -> true);

        Properties properties = new Properties();
        properties.setProperty("brokerName", "broker-b");
        properties.setProperty("brokerPermission", "4");
        properties.setProperty("unknownKey", "ignored");
        configuration.update(properties);

        assertEquals("broker-b", config.getBrokerName());
        assertEquals(4, config.getBrokerPermission());
        assertEquals("# cluster\nbrokerClusterName=DefaultCluster\n! name\nbrokerName=broker-b\n\nflushDiskType:ASYNC_FLUSH\nbrokerPermission=4\n",
            MixAll.file2String(file));
    }

    @Test
    public void testIncrementalPersistCreatesMissingFile() throws Exception {
        File file = new File(tempFolder.getRoot(), "missing/broker.conf");
        Configuration configuration = new Configuration(mock(Logger.class), file.getPath(), new UpdatableConfig());
        configuration.setIncrementalPersist(() -> true);

        Properties properties = new Properties();
        properties.setProperty("brokerName", "broker-b");
        configuration.update(properties);

        assertEquals("brokerName=broker-b\n", MixAll.file2String(file));
    }

    @Test
    public void testIncrementalPersistKeepsNonUtf8CommentBytes() throws Exception {
        File file = tempFolder.newFile("broker.conf");
        byte[] original = "# \u4e2d\u6587\u6ce8\u91ca\nbrokerName=broker-a\n".getBytes("GBK");
        Files.write(file.toPath(), original);
        Configuration configuration = new Configuration(mock(Logger.class), file.getPath(), new UpdatableConfig());
        configuration.setIncrementalPersist(() -> true);

        Properties properties = new Properties();
        properties.setProperty("brokerName", "broker-b");
        configuration.update(properties);

        assertArrayEquals("# \u4e2d\u6587\u6ce8\u91ca\nbrokerName=broker-b\n".getBytes("GBK"), Files.readAllBytes(file.toPath()));
        assertArrayEquals(original, Files.readAllBytes(new File(file.getPath() + ".bak").toPath()));
    }

    @Test
    public void testIncrementalPersistEscapesValue() throws Exception {
        File file = tempFolder.newFile("broker.conf");
        UpdatableConfig config = new UpdatableConfig();
        Configuration configuration = new Configuration(mock(Logger.class), file.getPath(), config);
        configuration.setIncrementalPersist(() -> true);

        Properties properties = new Properties();
        properties.setProperty("brokerName", "C:\\data\\store#\u4e2d\u6587");
        properties.setProperty("namesrvAddr", "127.0.0.1:9876;192.168.0.1:9876");
        configuration.update(properties);

        String written = MixAll.file2String(file);
        assertEquals("brokerName=C:\\\\data\\\\store#\\u4E2D\\u6587\nnamesrvAddr=127.0.0.1:9876;192.168.0.1:9876\n",
            written);

        Properties reloaded = new Properties();
        try (InputStream in = Files.newInputStream(file.toPath())) {
            reloaded.load(in);
        }
        assertEquals("C:\\data\\store#\u4e2d\u6587", config.getBrokerName());
        assertEquals("C:\\data\\store#\u4e2d\u6587", reloaded.getProperty("brokerName"));
        assertEquals("127.0.0.1:9876;192.168.0.1:9876", config.getNamesrvAddr());
        assertEquals("127.0.0.1:9876;192.168.0.1:9876", reloaded.getProperty("namesrvAddr"));
    }

    @Test
    public void testIncrementalPersistWritesEffectiveValuesOnly() throws Exception {
        File file = tempFolder.newFile("broker.conf");
        Files.write(file.toPath(), "# header\n".getBytes(StandardCharsets.ISO_8859_1));
        UpdatableConfig config = new UpdatableConfig();
        Configuration configuration = new Configuration(mock(Logger.class), file.getPath(), config);
        configuration.setIncrementalPersist(() -> true);

        // Invalid type or read-only field does not append defaults into the config file
        Properties invalidOnly = new Properties();
        invalidOnly.setProperty("brokerPermission", "4a");
        invalidOnly.setProperty("brokerClusterName", "IgnoredReadOnly");
        configuration.update(invalidOnly);

        assertEquals(6, config.getBrokerPermission());
        assertEquals("# header\n", MixAll.file2String(file));
        assertFalse(new File(file.getPath() + ".bak").exists());

        // Valid updates (including trimmed values and explicit default pinning) are persisted
        Properties valid = new Properties();
        valid.setProperty("brokerPermission", "6");
        valid.setProperty("brokerName", "  broker-b  ");
        configuration.update(valid);

        assertEquals(6, config.getBrokerPermission());
        assertEquals("broker-b", config.getBrokerName());
        assertEquals("# header\nbrokerName=broker-b\nbrokerPermission=6\n", MixAll.file2String(file));
    }

    @Test
    public void testIncrementalPersistSkipsRewriteWhenContentUnchanged() throws Exception {
        File file = tempFolder.newFile("broker.conf");
        Files.write(file.toPath(), "# header\nbrokerName=broker-a\n".getBytes(StandardCharsets.ISO_8859_1));
        UpdatableConfig config = new UpdatableConfig();
        Configuration configuration = new Configuration(mock(Logger.class), file.getPath(), config);
        configuration.setIncrementalPersist(() -> true);

        Properties first = new Properties();
        first.setProperty("brokerName", "broker-b");
        configuration.update(first);
        assertEquals("# header\nbrokerName=broker-a\n", MixAll.file2String(new File(file.getPath() + ".bak")));

        // Repeating the same update does not overwrite the previous .bak snapshot
        configuration.update(first);
        assertEquals("# header\nbrokerName=broker-b\n", MixAll.file2String(file));
        assertEquals("# header\nbrokerName=broker-a\n", MixAll.file2String(new File(file.getPath() + ".bak")));
    }

    @Test
    public void testIncrementalPersistHandlesNonStringPropertyValue() throws Exception {
        File file = tempFolder.newFile("broker.conf");
        MixAll.string2File("extKey=old\n", file.getPath());
        Properties ext = new Properties();
        ext.setProperty("extKey", "old");
        Configuration configuration = new Configuration(mock(Logger.class), file.getPath(), new UpdatableConfig());
        configuration.registerConfig(ext);
        configuration.setIncrementalPersist(() -> true);

        Properties properties = new Properties();
        properties.put("extKey", 42);
        configuration.update(properties);

        assertEquals("extKey=42\n", MixAll.file2String(file));
    }

    @Test
    public void testIncrementalPersistSkipsEmptyUpdateAndHandlesNullStorePath() throws Exception {
        File missing = new File(tempFolder.getRoot(), "not-created/broker.conf");
        Configuration configuration = new Configuration(mock(Logger.class), missing.getPath(), new UpdatableConfig());
        configuration.setIncrementalPersist(() -> true);

        Properties unknown = new Properties();
        unknown.setProperty("unknownKey", "ignored");
        configuration.update(unknown);

        assertFalse(missing.exists());
        assertFalse(new File(missing.getPath() + ".bak").exists());

        UpdatableConfig noPathTarget = new UpdatableConfig();
        Configuration noPathConfig = new Configuration(mock(Logger.class), noPathTarget);
        noPathConfig.setIncrementalPersist(() -> true);
        Properties valid = new Properties();
        valid.setProperty("brokerName", "broker-b");
        noPathConfig.update(valid);

        assertEquals("broker-b", noPathTarget.getBrokerName());
        assertEquals("broker-b", noPathConfig.getAllConfigs().getProperty("brokerName"));
    }

    @Test
    public void testSetIncrementalPersistNullFallsBackToFullPersist() throws Exception {
        File file = tempFolder.newFile("broker.conf");
        MixAll.string2File("# comment\nbrokerName=broker-a\n", file.getPath());
        Configuration configuration = new Configuration(mock(Logger.class), file.getPath(), new UpdatableConfig());
        configuration.setIncrementalPersist(() -> true);
        configuration.setIncrementalPersist(null);

        Properties properties = new Properties();
        properties.setProperty("brokerName", "broker-b");
        configuration.update(properties);

        assertEquals("brokerClusterName=DefaultCluster\nbrokerName=broker-b\nbrokerPermission=6\n"
            + "flushDiskType=ASYNC_FLUSH\nnamesrvAddr=127.0.0.1:9876\n", MixAll.file2String(file));
    }

    @Test
    public void testFullPersistByDefault() throws Exception {
        File file = tempFolder.newFile("broker.conf");
        MixAll.string2File("# cluster\nbrokerName=broker-a\n", file.getPath());
        Configuration configuration = new Configuration(mock(Logger.class), file.getPath(), new UpdatableConfig());

        Properties properties = new Properties();
        properties.setProperty("brokerName", "broker-b");
        configuration.update(properties);

        assertEquals("brokerClusterName=DefaultCluster\nbrokerName=broker-b\nbrokerPermission=6\n"
            + "flushDiskType=ASYNC_FLUSH\nnamesrvAddr=127.0.0.1:9876\n", MixAll.file2String(file));
    }

    @Test
    public void testIncrementalPersistConcurrentUpdatesMatchMemory() throws Exception {
        File file = tempFolder.newFile("broker.conf");
        MixAll.string2File("# header\nbrokerPermission=6\n", file.getPath());
        UpdatableConfig config = new UpdatableConfig();
        Configuration configuration = new Configuration(mock(Logger.class), file.getPath(), config);
        configuration.setIncrementalPersist(() -> true);

        int threads = 4;
        int iterations = 30;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int t = 0; t < threads; t++) {
                final int threadId = t;
                futures.add(executor.submit(() -> {
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    for (int i = 0; i < iterations; i++) {
                        Properties props = new Properties();
                        props.setProperty("brokerPermission", String.valueOf(threadId * 100 + i));
                        configuration.update(props);
                    }
                }));
            }
            start.countDown();
            for (Future<?> future : futures) {
                future.get();
            }
        } finally {
            executor.shutdownNow();
        }

        Properties reloaded = new Properties();
        try (InputStream in = Files.newInputStream(file.toPath())) {
            reloaded.load(in);
        }
        assertEquals(String.valueOf(config.getBrokerPermission()), reloaded.getProperty("brokerPermission"));
    }

    private static class TestConfig {
        private String customPath = "initial";
    }

    public static class UpdatableConfig {
        private String brokerClusterName = "DefaultCluster";
        private String brokerName = "broker-a";
        private int brokerPermission = 6;
        private String flushDiskType = "ASYNC_FLUSH";
        private String namesrvAddr = "127.0.0.1:9876";

        public String getBrokerName() {
            return brokerName;
        }

        public void setBrokerName(String brokerName) {
            this.brokerName = brokerName;
        }

        public int getBrokerPermission() {
            return brokerPermission;
        }

        public void setBrokerPermission(int brokerPermission) {
            this.brokerPermission = brokerPermission;
        }

        public String getNamesrvAddr() {
            return namesrvAddr;
        }

        public void setNamesrvAddr(String namesrvAddr) {
            this.namesrvAddr = namesrvAddr;
        }
    }
}
