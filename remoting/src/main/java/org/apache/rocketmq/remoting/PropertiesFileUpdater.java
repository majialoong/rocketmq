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

import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

final class PropertiesFileUpdater {
    private static final Pattern LINE_BREAK = Pattern.compile("\\r\\n|[\\r\\n]");
    private static final String WHITESPACE = " \t\f\r\n";
    private static final String KEY_TERMINATORS = WHITESPACE + "=:";

    private PropertiesFileUpdater() {
    }

    static void updateFile(Path path, Properties updates) throws IOException {
        // Match Properties.load(InputStream) and preserve the original bytes of untouched lines.
        byte[] original = Files.exists(path) ? Files.readAllBytes(path) : null;
        String content = original == null ? "" : new String(original, StandardCharsets.ISO_8859_1);
        String updated = updateContent(content, updates);
        if (content.equals(updated)) {
            return;
        }
        if (original != null) {
            Files.write(path.resolveSibling(path.getFileName() + ".bak"), original);
        } else if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }
        Files.write(path, updated.getBytes(StandardCharsets.ISO_8859_1));
    }

    static String updateContent(String content, Properties updates) throws IOException {
        // Properties.load uses the last occurrence of a key.
        List<String> parts = splitLogicalLines(content);
        Set<String> pendingKeys = new TreeSet<>(updates.stringPropertyNames());
        List<String> appendOnlyKeys = new ArrayList<>();
        Properties entry = new Properties();
        for (int i = parts.size() - 1; i >= 0 && !pendingKeys.isEmpty(); i -= 2) {
            String line = parts.get(i);
            int start = skipWhitespace(line, 0);
            if (start == line.length() || isComment(line, start)) {
                continue;
            }
            int end = findKeyEnd(line, start);
            String rawKey = line.substring(start, end);
            boolean plainKey = rawKey.indexOf('\\') < 0;
            // Escaped keys need Properties.load to determine their actual name.
            if (plainKey && !pendingKeys.contains(rawKey)) {
                continue;
            }
            entry.clear();
            try {
                entry.load(new StringReader(line));
                if (entry.isEmpty()) {
                    continue;
                }
            } catch (IllegalArgumentException malformed) {
                // Legacy full writes may contain unescaped paths. A plain key is still safe to replace.
                if (!plainKey) {
                    continue;
                }
            }
            String key = plainKey ? rawKey : entry.stringPropertyNames().iterator().next();
            String value = updates.getProperty(key);
            if (!pendingKeys.remove(key) || value.equals(entry.getProperty(key))) {
                continue;
            }
            // JDKs disagree on comments after an empty continuation. Preserve the whole block.
            if (!plainKey && startsWithContinuedComment(rawKey)) {
                appendOnlyKeys.add(key);
            } else {
                parts.set(i, buildValuePrefix(line, end) + escape(value, false));
            }
        }

        pendingKeys.addAll(appendOnlyKeys);
        if (pendingKeys.isEmpty()) {
            return String.join("", parts);
        }
        Matcher breaks = LINE_BREAK.matcher(content);
        String newline = breaks.find() ? breaks.group() : "\n";
        int lastIndex = parts.size() - 1;
        String last = parts.get(lastIndex);
        if (!last.isEmpty()) {
            parts.add(isContinued(last) ? newline + newline : newline);
        } else if (lastIndex >= 2 && isContinued(parts.get(lastIndex - 2))) {
            // Repeat the final separator so a trailing CR and a new LF cannot merge into CRLF.
            parts.add(parts.get(lastIndex - 1));
        }
        for (String key : pendingKeys) {
            parts.add(escape(key, true) + "=" + escape(updates.getProperty(key), false) + newline);
        }
        return String.join("", parts);
    }

    // Alternate logical lines and their original separators, including mixed CRLF and LF.
    private static List<String> splitLogicalLines(String content) {
        List<String> parts = new ArrayList<>();
        Matcher breaks = LINE_BREAK.matcher(content);
        int start = 0;
        while (breaks.find()) {
            String line = content.substring(start, breaks.start());
            if (breaks.end() == content.length() || !isContinued(line)) {
                parts.add(line);
                parts.add(breaks.group());
                start = breaks.end();
            }
        }
        parts.add(content.substring(start));
        return parts;
    }

    private static boolean isContinued(String line) {
        int end = line.length();
        while (end > 0 && line.charAt(end - 1) == '\\') {
            end--;
        }
        return (line.length() - end) % 2 == 1 && !isComment(line, skipWhitespace(line, 0));
    }

    private static boolean startsWithContinuedComment(String rawKey) {
        int start = 0;
        while (rawKey.startsWith("\\\n", start) || rawKey.startsWith("\\\r", start)) {
            start = skipWhitespace(rawKey, start + 1);
        }
        return isComment(rawKey, start);
    }

    private static boolean isComment(String line, int start) {
        return line.startsWith("#", start) || line.startsWith("!", start);
    }

    private static int skipWhitespace(String line, int index) {
        while (index < line.length() && WHITESPACE.indexOf(line.charAt(index)) >= 0) {
            index++;
        }
        return index;
    }

    private static int findKeyEnd(String line, int index) {
        while (index < line.length() && KEY_TERMINATORS.indexOf(line.charAt(index)) < 0) {
            char c = line.charAt(index++);
            if (c == '\\' && index < line.length()) {
                // Skip an escaped character or the indentation of a continued key.
                char next = line.charAt(index);
                index = next == '\r' || next == '\n' ? skipWhitespace(line, index) : index + 1;
            }
        }
        return index;
    }

    private static String buildValuePrefix(String line, int keyEnd) {
        if (keyEnd == line.length()) {
            // A bare key needs a separator. A dangling backslash would escape it.
            return (isContinued(line) ? line.substring(0, keyEnd - 1) : line) + "=";
        }
        int index = skipWhitespace(line, keyEnd);
        if (index < line.length() && "=:".indexOf(line.charAt(index)) >= 0) {
            index = skipWhitespace(line, index + 1);
        }
        return line.substring(0, index);
    }

    private static String escape(String text, boolean isKey) {
        StringBuilder result = new StringBuilder();
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c < ' ' || c > '~') {
                result.append(String.format("\\u%04X", (int) c));
            } else {
                if (c == '\\' || (isKey || i == 0) && " =:#!".indexOf(c) >= 0) {
                    result.append('\\');
                }
                result.append(c);
            }
        }
        return result.toString();
    }
}
