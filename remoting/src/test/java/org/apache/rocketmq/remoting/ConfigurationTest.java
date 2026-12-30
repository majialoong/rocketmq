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
import java.util.Properties;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.mockito.Mockito.mock;

public class ConfigurationTest {
    @Rule
    public TemporaryFolder tempFolder = new TemporaryFolder();

    @Test
    public void testFullPersistenceByDefault() throws Exception {
        File file = tempFolder.newFile();
        MixAll.string2File("# original\nport = 8000\n", file.getPath());
        Configuration config = new Configuration(mock(Logger.class), file.getPath(), new TestConfig());
        Properties updates = new Properties();
        updates.setProperty("port", "9000");
        config.update(updates);

        assertEquals("customPath=initial\nport=9000\n", MixAll.file2String(file));
    }

    @Test
    public void testIncrementalPersistenceOnlyWritesAppliedAndRegisteredKeys() throws Exception {
        File file = new File(tempFolder.getRoot(), "config/broker.conf");
        Configuration config = new Configuration(mock(Logger.class), file.getPath(), new TestConfig());
        config.setIncrementalPersistenceSupplier(() -> true);
        Properties extension = new Properties();
        extension.setProperty("pluginKey", "old");
        config.registerConfig(extension);

        Properties updates = new Properties();
        updates.setProperty("port", "invalid");
        updates.setProperty("customPath", "readOnly");
        updates.setProperty("unknown", "ignored");
        config.update(updates);
        assertFalse(file.exists());

        updates.clear();
        updates.setProperty("port", "8000");
        updates.setProperty("pluginKey", "new");
        config.update(updates);
        assertEquals("pluginKey=new\nport=8000\n", MixAll.file2String(file));
    }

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

    public static class TestConfig {
        private String customPath = "initial";
        private int port = 8000;

        public void setPort(int port) {
            this.port = port;
        }
    }
}
