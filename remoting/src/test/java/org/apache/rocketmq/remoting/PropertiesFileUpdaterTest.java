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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class PropertiesFileUpdaterTest {
    @Rule
    public TemporaryFolder tempFolder = new TemporaryFolder();

    @Test
    public void testKeepLayoutAndChangeOnlyLastOccurrence() throws Exception {
        String before = "# broker\r\nbrokerName=first\r\n\n! overrides\n  brokerName = old\r\n"
            + "listenPort: 10911\npluginKey\tvalue\nother = {\"a\":\"b=c\"}";
        Properties updates = new Properties();
        updates.setProperty("brokerName", "broker-a");
        updates.setProperty("listenPort", "10921");
        updates.setProperty("pluginKey", ":new");
        assertEquals("# broker\r\nbrokerName=first\r\n\n! overrides\n  brokerName = broker-a\r\n"
            + "listenPort: 10921\npluginKey\t\\:new\nother = {\"a\":\"b=c\"}",
            PropertiesFileUpdater.updateContent(before, updates));
    }

    @Test
    public void testContinuationAndEscapedKeys() throws Exception {
        String before = "other=keep\\\n  brokerName=fake\n# comment\\\nbrokerName=old\\\n  name\nk\\=1:value\n";
        Properties updates = new Properties();
        updates.setProperty("brokerName", "broker-b");
        updates.setProperty("k=1", "updated");
        assertEquals("other=keep\\\n  brokerName=fake\n# comment\\\nbrokerName=broker-b\nk\\=1:updated\n",
            PropertiesFileUpdater.updateContent(before, updates));
    }

    @Test
    public void testCommentAfterEmptyContinuation() throws Exception {
        String before = "   \\\n# comment\\\nport=8000\n";
        Properties updates = new Properties();
        updates.setProperty("port", "9000");

        // JDKs differ on whether the second line is a comment or part of a property.
        Properties expected = load(before);
        expected.putAll(updates);
        String result = PropertiesFileUpdater.updateContent(before, updates);
        assertEquals(before + "port=9000\n", result);
        assertEquals(expected, load(result));
        assertEquals(result, PropertiesFileUpdater.updateContent(result, updates));
    }

    @Test
    public void testUpdateAfterEmptyContinuationInPlace() throws Exception {
        Properties updates = new Properties();
        updates.setProperty("port", "9000");
        String result = PropertiesFileUpdater.updateContent("  \\\r\n  port = 8000\r\n", updates);
        assertEquals("  \\\r\n  port = 9000\r\n", result);
        assertEquals(updates, load(result));
    }

    @Test
    public void testPreserveKeySpellingAndSeparators() throws Exception {
        String before = "  broker\\\r\n    Name  :  old\r\n"
            + "plugin\\ key\\:id\t= old\r\n"
            + "path\\\\: old";
        Properties updates = new Properties();
        updates.setProperty("brokerName", "broker-a");
        updates.setProperty("plugin key:id", "new");
        updates.setProperty("path\\", "data");

        String result = PropertiesFileUpdater.updateContent(before, updates);
        assertEquals("  broker\\\r\n    Name  :  broker-a\r\n"
            + "plugin\\ key\\:id\t= new\r\n"
            + "path\\\\: data", result);
        assertEquals(updates, load(result));
    }

    @Test
    public void testFillEmptyValues() throws Exception {
        String before = "  brokerName\nlistenPort \t:  \nport\t\npath\\";
        Properties updates = new Properties();
        updates.setProperty("brokerName", "broker-a");
        updates.setProperty("listenPort", "10911");
        updates.setProperty("port", "8080");
        updates.setProperty("path", "data");
        assertEquals("  brokerName=broker-a\nlistenPort \t:  10911\nport\t8080\npath=data",
            PropertiesFileUpdater.updateContent(before, updates));
    }

    @Test
    public void testLastEscapedKeyAlreadyHasRequestedValue() throws Exception {
        String before = "brokerName=first\nbroker\\u004Eame = broker-\\u0061\n";
        Properties updates = new Properties();
        updates.setProperty("brokerName", "broker-a");
        assertEquals(before, PropertiesFileUpdater.updateContent(before, updates));
    }

    @Test
    public void testAppendAfterUnfinishedContinuation() throws Exception {
        Properties updates = new Properties();
        updates.setProperty("port", "9000");
        for (String original : new String[] {"path=data\\", "path=data\\\r", "path=data\\\r\n", "a=1\npath=data\\\r"}) {
            Properties expected = load(original);
            expected.putAll(updates);
            assertEquals(expected, load(PropertiesFileUpdater.updateContent(original, updates)));
        }
    }

    @Test
    public void testReplaceUnfinishedContinuationPreservesFinalLineBreak() throws Exception {
        Properties updates = new Properties();
        updates.setProperty("path", "dir");
        for (String newline : new String[] {"\n", "\r", "\r\n"}) {
            String expected = "a=1\npath=dir" + newline;
            assertEquals(expected, PropertiesFileUpdater.updateContent("a=1\npath=data\\" + newline, updates));
            assertEquals(expected, PropertiesFileUpdater.updateContent("a=1\npath\\" + newline, updates));
        }
    }

    @Test
    public void testReplaceMalformedUnicodeValueFromLegacyPersistence() throws Exception {
        String before = "# C:\\Users\\admin\\upload\n"
            + "  storePathRootDir = C:\\Users\\admin\\upload\\store\n";
        Properties updates = new Properties();
        updates.setProperty("storePathRootDir", "C:\\Users\\admin\\upload\\fixed");

        String result = PropertiesFileUpdater.updateContent(before, updates);
        assertEquals("# C:\\Users\\admin\\upload\n"
            + "  storePathRootDir = C:\\\\Users\\\\admin\\\\upload\\\\fixed\n", result);
        assertEquals(updates, load(result));
    }

    @Test
    public void testPreserveUnrelatedMalformedEntry() throws Exception {
        String malformed = "bad\\ key = C:\\Users\\admin\\upload\n";
        Properties updates = new Properties();
        updates.setProperty("port", "10911");
        assertEquals("port=10911\n" + malformed, PropertiesFileUpdater.updateContent("port=8000\n" + malformed, updates));
    }

    @Test
    public void testAppendAndReloadSpecialValues() throws Exception {
        String before = "# paths\r\npath=old";
        Properties updates = new Properties();
        updates.setProperty("path", "C:\\data\\store");
        updates.setProperty("namesrvAddr", "127.0.0.1:9876;127.0.0.2:9876");
        updates.setProperty("a b", " \u4e2d\u6587\nnext=123");
        String result = PropertiesFileUpdater.updateContent(before, updates);
        assertEquals("# paths\r\npath=C:\\\\data\\\\store\r\na\\ b=\\ \\u4E2D\\u6587\\u000Anext=123\r\n"
            + "namesrvAddr=127.0.0.1:9876;127.0.0.2:9876\r\n", result);
        assertEquals(updates, load(result));
    }

    @Test
    public void testUnchangedBytesAndBackupOnRepeatedUpdate() throws Exception {
        Path file = tempFolder.newFile("broker.conf").toPath();
        String original = "# \u00ff\nport = 1\n";
        Files.write(file, original.getBytes(StandardCharsets.ISO_8859_1));
        Properties updates = new Properties();
        updates.setProperty("port", "2");
        PropertiesFileUpdater.updateFile(file, updates);
        PropertiesFileUpdater.updateFile(file, updates);

        assertArrayEquals("# \u00ff\nport = 2\n".getBytes(StandardCharsets.ISO_8859_1), Files.readAllBytes(file));
        assertArrayEquals(original.getBytes(StandardCharsets.ISO_8859_1), Files.readAllBytes(file.resolveSibling("broker.conf.bak")));
    }

    private static Properties load(String content) throws IOException {
        Properties properties = new Properties();
        properties.load(new ByteArrayInputStream(content.getBytes(StandardCharsets.ISO_8859_1)));
        return properties;
    }
}
