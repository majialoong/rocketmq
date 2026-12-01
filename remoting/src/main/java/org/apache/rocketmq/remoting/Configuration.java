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
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Properties;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.remoting.protocol.DataVersion;

public class Configuration {

    private final Logger log;

    private List<Object> configObjectList = new ArrayList<>(4);
    private String storePath;
    private boolean storePathFromConfig = false;
    private Object storePathObject;
    private Field storePathField;
    private DataVersion dataVersion = new DataVersion();
    private ReadWriteLock readWriteLock = new ReentrantReadWriteLock();
    private volatile BooleanSupplier incrementalPersist = () -> false;
    /**
     * All properties include configs in object and extend properties.
     */
    private Properties allConfigs = new Properties();

    public Configuration(Logger log) {
        this.log = log;
    }

    public Configuration(Logger log, Object... configObjects) {
        this.log = log;
        if (configObjects == null || configObjects.length == 0) {
            return;
        }
        for (Object configObject : configObjects) {
            if (configObject == null) {
                continue;
            }
            registerConfig(configObject);
        }
    }

    public Configuration(Logger log, String storePath, Object... configObjects) {
        this(log, configObjects);
        this.storePath = storePath;
    }

    /**
     * register config object
     *
     * @return the current Configuration object
     */
    public Configuration registerConfig(Object configObject) {
        try {
            readWriteLock.writeLock().lockInterruptibly();

            try {

                Properties registerProps = MixAll.object2Properties(configObject);

                merge(registerProps, this.allConfigs);

                configObjectList.add(configObject);
            } finally {
                readWriteLock.writeLock().unlock();
            }
        } catch (InterruptedException e) {
            log.error("registerConfig lock error");
        }
        return this;
    }

    /**
     * register config properties
     *
     * @return the current Configuration object
     */
    public Configuration registerConfig(Properties extProperties) {
        if (extProperties == null) {
            return this;
        }

        try {
            readWriteLock.writeLock().lockInterruptibly();

            try {
                merge(extProperties, this.allConfigs);
            } finally {
                readWriteLock.writeLock().unlock();
            }
        } catch (InterruptedException e) {
            log.error("register lock error. {}" + extProperties);
        }

        return this;
    }

    /**
     * The store path will be gotten from the field of object.
     *
     * @throws java.lang.RuntimeException if the field of object is not exist.
     */
    public void setStorePathFromConfig(Object object, String fieldName) {
        assert object != null;

        try {
            readWriteLock.writeLock().lockInterruptibly();

            try {
                this.storePathFromConfig = true;
                this.storePathObject = object;
                // check
                this.storePathField = object.getClass().getDeclaredField(fieldName);
                assert this.storePathField != null
                    && !Modifier.isStatic(this.storePathField.getModifiers());
                this.storePathField.setAccessible(true);
            } catch (NoSuchFieldException e) {
                throw new RuntimeException(e);
            } finally {
                readWriteLock.writeLock().unlock();
            }
        } catch (InterruptedException e) {
            log.error("setStorePathFromConfig lock error");
        }
    }

    private String getStorePath() {
        String realStorePath = null;
        try {
            readWriteLock.readLock().lockInterruptibly();

            try {
                realStorePath = getStorePathInternal();
            } finally {
                readWriteLock.readLock().unlock();
            }
        } catch (InterruptedException e) {
            log.error("getStorePath lock error");
        }

        return realStorePath;
    }

    private String getStorePathInternal() {
        String realStorePath = this.storePath;

        if (this.storePathFromConfig) {
            try {
                realStorePath = (String) storePathField.get(this.storePathObject);
            } catch (IllegalAccessException e) {
                log.error("getStorePath error, ", e);
            }
        }

        return realStorePath;
    }

    public void setStorePath(final String storePath) {
        this.storePath = storePath;
    }

    /**
     * When the supplier returns true, {@link #update(Properties)} only rewrites the updated keys in the store file
     * and keeps everything else (comments, order, other keys) untouched, instead of dumping all configs.
     */
    public void setIncrementalPersist(BooleanSupplier incrementalPersist) {
        this.incrementalPersist = incrementalPersist != null ? incrementalPersist : () -> false;
    }

    public void update(Properties properties) {
        boolean fullPersist = false;
        try {
            readWriteLock.writeLock().lockInterruptibly();

            try {
                // the property must be exist when update
                Map<String, Object> previousValues = mergeIfExist(properties, this.allConfigs);

                for (Object configObject : configObjectList) {
                    // not allConfigs to update...
                    MixAll.properties2Object(properties, configObject);
                }

                this.dataVersion.nextVersion();

                if (incrementalPersist.getAsBoolean()) {
                    refreshAllConfigs();
                    Properties effective = new Properties();
                    for (Entry<String, Object> entry : previousValues.entrySet()) {
                        String key = entry.getKey();
                        Object value = this.allConfigs.get(key);
                        if (value == null) {
                            continue;
                        }
                        String after = value.toString();
                        String before = entry.getValue() != null ? entry.getValue().toString() : null;
                        Object requestedObj = properties.get(key);
                        String requested = requestedObj != null ? requestedObj.toString().trim() : null;
                        // Skip keys whose update did not take effect (e.g. invalid type or read-only field)
                        if (after.equals(before) && !after.equals(requested)) {
                            continue;
                        }
                        effective.setProperty(key, after);
                    }
                    persistIncrementallyInternal(effective);
                } else {
                    fullPersist = true;
                }

            } finally {
                readWriteLock.writeLock().unlock();
            }
        } catch (InterruptedException e) {
            log.error("update lock error, {}", properties);
            return;
        }

        if (fullPersist) {
            persist();
        }
    }

    private void persistIncrementallyInternal(Properties updated) {
        if (updated.isEmpty()) {
            return;
        }
        String storePathStr = getStorePathInternal();
        if (storePathStr == null || storePathStr.isEmpty()) {
            log.warn("persistIncrementally skipped because storePath is empty");
            return;
        }
        try {
            // ISO-8859-1 maps every byte to one char, so the untouched lines are written back byte by byte
            // whatever the file encoding is, the same way Properties#load(InputStream) reads the file
            Path storePath = Paths.get(storePathStr);
            byte[] original = Files.exists(storePath) ? Files.readAllBytes(storePath) : null;
            String content = original != null ? new String(original, StandardCharsets.ISO_8859_1) : "";
            String updatedContent = PropertiesFileUpdater.update(content, updated);
            if (original != null && updatedContent.equals(content)) {
                return;
            }
            if (original != null) {
                Files.write(Paths.get(storePath + ".bak"), original);
            } else if (storePath.getParent() != null) {
                Files.createDirectories(storePath.getParent());
            }
            Files.write(storePath, updatedContent.getBytes(StandardCharsets.ISO_8859_1));
        } catch (IOException e) {
            log.error("persistIncrementally error, ", e);
        }
    }

    public void persist() {
        try {
            readWriteLock.readLock().lockInterruptibly();

            try {
                String allConfigs = getAllConfigsInternal();

                MixAll.string2File(allConfigs, getStorePath());
            } catch (IOException e) {
                log.error("persist string2File error, ", e);
            } finally {
                readWriteLock.readLock().unlock();
            }
        } catch (InterruptedException e) {
            log.error("persist lock error");
        }
    }

    public String getAllConfigsFormatString() {
        try {
            readWriteLock.readLock().lockInterruptibly();

            try {

                return getAllConfigsInternal();

            } finally {
                readWriteLock.readLock().unlock();
            }
        } catch (InterruptedException e) {
            log.error("getAllConfigsFormatString lock error");
        }

        return null;
    }

    public String getClientConfigsFormatString(List<String> clientKeys) {
        try {
            readWriteLock.readLock().lockInterruptibly();

            try {

                return getClientConfigsInternal(clientKeys);

            } finally {
                readWriteLock.readLock().unlock();
            }
        } catch (InterruptedException e) {
            log.error("getAllConfigsFormatString lock error");
        }

        return null;
    }

    public String getDataVersionJson() {
        return this.dataVersion.toJson();
    }

    public Properties getAllConfigs() {
        try {
            readWriteLock.readLock().lockInterruptibly();

            try {

                return this.allConfigs;

            } finally {
                readWriteLock.readLock().unlock();
            }
        } catch (InterruptedException e) {
            log.error("getAllConfigs lock error");
        }

        return null;
    }

    public Properties getAllConfigsSnapshot() {
        try {
            readWriteLock.readLock().lockInterruptibly();

            try {
                refreshAllConfigs();
                Properties snapshot = new Properties();
                snapshot.putAll(this.allConfigs);
                return snapshot;
            } finally {
                readWriteLock.readLock().unlock();
            }
        } catch (InterruptedException e) {
            log.error("getAllConfigsSnapshot lock error");
        }

        return null;
    }

    private String getAllConfigsInternal() {
        refreshAllConfigs();
        return MixAll.properties2String(this.allConfigs, true);
    }

    private void refreshAllConfigs() {
        for (Object configObject : this.configObjectList) {
            Properties properties = MixAll.object2Properties(configObject);
            if (properties != null) {
                merge(properties, this.allConfigs);
            } else {
                log.warn("refreshAllConfigs object2Properties is null, {}", configObject.getClass());
            }
        }
    }

    private String getClientConfigsInternal(List<String> clientConigKeys) {
        StringBuilder stringBuilder = new StringBuilder();
        Properties clientProperties = new Properties();

        // reload from config object ?
        for (Object configObject : this.configObjectList) {
            Properties properties = MixAll.object2Properties(configObject);

            for (String nameNow : clientConigKeys) {
                if (properties.containsKey(nameNow)) {
                    clientProperties.put(nameNow, properties.get(nameNow));
                }
            }

        }
        stringBuilder.append(MixAll.properties2String(clientProperties));

        return stringBuilder.toString();
    }

    private void merge(Properties from, Properties to) {
        for (Entry<Object, Object> next : from.entrySet()) {
            Object fromObj = next.getValue(), toObj = to.get(next.getKey());
            if (toObj != null && !toObj.equals(fromObj)) {
                log.info("Replace, key: {}, value: {} -> {}", next.getKey(), toObj, fromObj);
            }
            to.put(next.getKey(), fromObj);
        }
    }

    /**
     * @return map of merged keys to their previous values
     */
    private Map<String, Object> mergeIfExist(Properties from, Properties to) {
        Map<String, Object> previousValues = new LinkedHashMap<>();
        for (Entry<Object, Object> next : from.entrySet()) {
            if (!to.containsKey(next.getKey())) {
                continue;
            }

            Object fromObj = next.getValue(), toObj = to.get(next.getKey());
            if (toObj != null && !toObj.equals(fromObj)) {
                log.info("Replace, key: {}, value: {} -> {}", next.getKey(), toObj, fromObj);
            }
            to.put(next.getKey(), fromObj);
            previousValues.put(next.getKey().toString(), toObj);
        }
        return previousValues;
    }

}
