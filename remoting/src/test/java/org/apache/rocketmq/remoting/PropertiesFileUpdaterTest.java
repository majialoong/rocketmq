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
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class PropertiesFileUpdaterTest {

    @Test
    public void testUpdateHandlesContinuationLines() throws Exception {
        Properties updated = new Properties();
        updated.setProperty("brokerName", "broker-b");
        String content = "a=1,\\\n  brokerName=fake\nbrokerName=broker-a,\\\n  continued\n# tail\\\nb=2\n";

        assertEquals("a=1,\\\n  brokerName=fake\nbrokerName=broker-b\n# tail\\\nb=2\n",
            PropertiesFileUpdater.update(content, updated));
    }

    @Test
    public void testUpdateAppendsAfterTrailingContinuation() throws Exception {
        Properties updated = new Properties();
        updated.setProperty("b", "2");

        String[] inputs = {
            "a=1\\",
            "a=1\\\n",
            "a=1\\\n# cont\\",
            "a=1\\\n# cont\\\n"
        };
        for (String input : inputs) {
            String output = PropertiesFileUpdater.update(input, updated);
            Properties reloaded = new Properties();
            reloaded.load(new ByteArrayInputStream(output.getBytes(StandardCharsets.ISO_8859_1)));
            assertEquals("2", reloaded.getProperty("b"));
            assertFalse(reloaded.getProperty("a").contains("b=2"));
        }

        assertEquals("# comment\\\nb=2\n", PropertiesFileUpdater.update("# comment\\\n", updated));
    }

    @Test
    public void testUpdateMatchesEscapedAndContinuedKeys() throws Exception {
        Properties updated = new Properties();
        updated.setProperty("k=1", "newVal");
        updated.setProperty("brokerName", "broker-b");

        String content = "k\\=1=oldVal\nbroker\\\nName=broker-a\n";
        String output = PropertiesFileUpdater.update(content, updated);
        assertEquals("k\\=1=newVal\nbrokerName=broker-b\n", output);
    }

    @Test
    public void testUpdateKeepsCrlfAndReplacesDuplicates() throws Exception {
        Properties updated = new Properties();
        updated.setProperty("b", "3");
        updated.setProperty("c", "4");

        assertEquals("a=1\r\nb=3\r\nb=3\r\nc=4\r\n",
            PropertiesFileUpdater.update("a=1\r\nb=2\r\nb=5", updated));
    }
}
