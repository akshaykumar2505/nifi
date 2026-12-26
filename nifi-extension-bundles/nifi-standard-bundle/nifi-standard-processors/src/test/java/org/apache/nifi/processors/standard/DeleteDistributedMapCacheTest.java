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
package org.apache.nifi.processors.standard;

import org.apache.nifi.distributed.cache.client.DistributedMapCacheClient;
import org.apache.nifi.distributed.cache.client.Serializer;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DeleteDistributedMapCacheTest {

    private static final String SERVICE_ID = "cache-service";
    private static final String KEY_ATTRIBUTE = "cache.key";
    private static final String KEY = "key";
    private static final String OTHER_KEY = "other-key";
    private static final String VALUE = "value";

    private static final Serializer<String> SERIALIZER = new PutDistributedMapCache.StringSerializer();

    private final MockCacheService cacheService = new MockCacheService();

    private TestRunner runner;

    @BeforeEach
    void setRunner() throws InitializationException {
        runner = TestRunners.newTestRunner(DeleteDistributedMapCache.class);
        runner.setProperty(DeleteDistributedMapCache.CACHE_ENTRY_IDENTIFIER, "${%s}".formatted(KEY_ATTRIBUTE));
        setCacheService(cacheService);
    }

    @Test
    void testCacheEntryDeleted() {
        cacheService.put(KEY, VALUE, SERIALIZER, SERIALIZER);
        cacheService.put(OTHER_KEY, VALUE, SERIALIZER, SERIALIZER);

        runner.enqueue(VALUE, Map.of(KEY_ATTRIBUTE, KEY));
        runner.run();

        runner.assertAllFlowFilesTransferred(DeleteDistributedMapCache.REL_SUCCESS, 1);
        assertFalse(cacheService.containsKey(KEY, SERIALIZER));
        assertTrue(cacheService.containsKey(OTHER_KEY, SERIALIZER));
    }

    @Test
    void testCacheEntryNotFound() {
        cacheService.put(OTHER_KEY, VALUE, SERIALIZER, SERIALIZER);

        runner.enqueue(VALUE, Map.of(KEY_ATTRIBUTE, KEY));
        runner.run();

        runner.assertAllFlowFilesTransferred(DeleteDistributedMapCache.REL_NOT_FOUND, 1);
        assertTrue(cacheService.containsKey(OTHER_KEY, SERIALIZER));
    }

    @Test
    void testCacheKeyBlank() {
        runner.enqueue(VALUE);
        runner.run();

        runner.assertAllFlowFilesTransferred(DeleteDistributedMapCache.REL_FAILURE, 1);
        runner.assertPenalizeCount(1);
    }

    @Test
    void testCacheCommunicationFailed() throws InitializationException, IOException {
        final DistributedMapCacheClient failingCacheService = mock(DistributedMapCacheClient.class);
        when(failingCacheService.getIdentifier()).thenReturn(SERVICE_ID);
        when(failingCacheService.remove(any(), any())).thenThrow(new IOException("Connection failed"));
        setCacheService(failingCacheService);

        runner.enqueue(VALUE, Map.of(KEY_ATTRIBUTE, KEY));
        runner.run();

        runner.assertAllFlowFilesTransferred(DeleteDistributedMapCache.REL_FAILURE, 1);
        runner.assertPenalizeCount(1);
    }

    private void setCacheService(final DistributedMapCacheClient service) throws InitializationException {
        runner.addControllerService(SERVICE_ID, service);
        runner.enableControllerService(service);
        runner.setProperty(DeleteDistributedMapCache.DISTRIBUTED_CACHE_SERVICE, SERVICE_ID);
    }
}
