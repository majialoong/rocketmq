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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Incrementally updates entries in a Java {@code .properties} text while keeping
 * comments, blank lines, ordering, untouched keys and line separators intact.
 */
final class PropertiesFileUpdater {

    private static final Pattern COMMENT_OR_BLANK_LINE = Pattern.compile("[ \\t\\f]*([#!]|$)");
    private static final Pattern PROPERTY_KEY = Pattern.compile("[ \\t\\f]*([^ \\t\\f=:]+)");

    private PropertiesFileUpdater() {
    }

    /**
     * Replace the lines of the updated keys in a properties file content and append the keys not found.
     * Comments, blank lines, other keys and line separators are kept as is.
     */
    static String update(String content, Properties updated) throws IOException {
        String[] lines = content.split("\r?\n", -1);
        List<String> result = new ArrayList<>(lines.length + updated.size());
        Set<String> pending = new TreeSet<>(updated.stringPropertyNames());
        boolean trailingEmptyIsSentinel = false;
        boolean endsWithOpenContinuation = false;
        for (int i = 0; i < lines.length; i++) {
            if (COMMENT_OR_BLANK_LINE.matcher(lines[i]).lookingAt()) {
                result.add(lines[i]);
                trailingEmptyIsSentinel = i == lines.length - 1 && lines[i].isEmpty();
                endsWithOpenContinuation = false;
                continue;
            }
            // a logical line may span several physical lines ending with an odd number of backslashes
            int end = i;
            while (end + 1 < lines.length && isContinued(lines[end])) {
                end++;
            }
            String key = extractKey(lines, i, end);
            if (key != null && updated.containsKey(key)) {
                result.add(propertyLine(key, updated.getProperty(key)));
                pending.remove(key);
                trailingEmptyIsSentinel = false;
                endsWithOpenContinuation = false;
            } else {
                result.addAll(Arrays.asList(lines).subList(i, end + 1));
                trailingEmptyIsSentinel = false;
                endsWithOpenContinuation = isContinued(lines[end]);
            }
            i = end;
        }
        if (!pending.isEmpty()) {
            if (trailingEmptyIsSentinel) {
                result.remove(result.size() - 1);
            } else if (endsWithOpenContinuation) {
                result.add("");
            }
            for (String key : pending) {
                result.add(propertyLine(key, updated.getProperty(key)));
            }
            result.add("");
        }
        return String.join(content.contains("\r\n") ? "\r\n" : "\n", result);
    }

    private static String extractKey(String[] lines, int start, int end) throws IOException {
        Matcher matcher = PROPERTY_KEY.matcher(lines[start]);
        if (!matcher.lookingAt()) {
            return null;
        }
        String rawKey = matcher.group(1);
        if (rawKey.indexOf('\\') < 0) {
            return rawKey;
        }
        String logicalLine = String.join("\n", Arrays.asList(lines).subList(start, end + 1));
        Properties single = new Properties();
        single.load(new ByteArrayInputStream(logicalLine.getBytes(StandardCharsets.ISO_8859_1)));
        return single.stringPropertyNames().stream().findFirst().orElse(null);
    }

    /**
     * Format a property entry with escaping compatible with {@link Properties#load(java.io.InputStream)},
     * without over-escaping ':', '=', '#', '!' inside values.
     */
    private static String propertyLine(String key, String value) {
        return escapeProperty(key, true) + "=" + escapeProperty(value, false);
    }

    private static String escapeProperty(String text, boolean isKey) {
        StringBuilder sb = new StringBuilder(text.length());
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case ' ':
                    if (isKey || i == 0) {
                        sb.append('\\');
                    }
                    sb.append(' ');
                    break;
                case '\t':
                    sb.append("\\t");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\r':
                    sb.append("\\r");
                    break;
                case '\f':
                    sb.append("\\f");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                case '=':
                case ':':
                case '#':
                case '!':
                    if (isKey) {
                        sb.append('\\');
                    }
                    sb.append(c);
                    break;
                default:
                    if (c < 0x0020 || c > 0x007e) {
                        sb.append(String.format("\\u%04X", (int) c));
                    } else {
                        sb.append(c);
                    }
                    break;
            }
        }
        return sb.toString();
    }

    private static boolean isContinued(String line) {
        int backslashes = 0;
        for (int i = line.length() - 1; i >= 0 && line.charAt(i) == '\\'; i--) {
            backslashes++;
        }
        return backslashes % 2 == 1;
    }
}
