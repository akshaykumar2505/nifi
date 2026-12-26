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
package org.apache.nifi.runtime.manifest.impl;

import org.apache.nifi.c2.protocol.component.api.ComponentManifest;
import org.apache.nifi.c2.protocol.component.api.RuntimeManifest;
import org.apache.nifi.c2.protocol.component.api.UseCase;
import org.apache.nifi.extension.manifest.Extension;
import org.apache.nifi.extension.manifest.ExtensionManifest;
import org.apache.nifi.extension.manifest.ExtensionType;
import org.apache.nifi.runtime.manifest.ExtensionManifestContainer;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class StandardRuntimeManifestBuilderTest {

    private static final String USE_CASE_DESCRIPTION = "Use Case Description";
    private static final String USE_CASE_CONFIGURATION = "Use Case Configuration";
    private static final String USE_CASE_NOTES = "Use Case Notes";
    private static final List<String> USE_CASE_KEYWORDS = List.of("first", "second");

    @Test
    void testProcessorUseCases() {
        final ComponentManifest componentManifest = buildComponentManifest(ExtensionType.PROCESSOR);

        assertUseCaseFound(componentManifest.getProcessors().getFirst().getUseCases());
    }

    @Test
    void testControllerServiceUseCases() {
        final ComponentManifest componentManifest = buildComponentManifest(ExtensionType.CONTROLLER_SERVICE);

        assertUseCaseFound(componentManifest.getControllerServices().getFirst().getUseCases());
    }

    private ComponentManifest buildComponentManifest(final ExtensionType extensionType) {
        final org.apache.nifi.extension.manifest.UseCase useCase = new org.apache.nifi.extension.manifest.UseCase();
        useCase.setDescription(USE_CASE_DESCRIPTION);
        useCase.setConfiguration(USE_CASE_CONFIGURATION);
        useCase.setNotes(USE_CASE_NOTES);
        useCase.setKeywords(USE_CASE_KEYWORDS);

        final Extension extension = new Extension();
        extension.setName("org.apache.nifi.TestComponent");
        extension.setType(extensionType);
        extension.setUseCases(List.of(useCase));

        final ExtensionManifest extensionManifest = new ExtensionManifest();
        extensionManifest.setGroupId("org.apache.nifi");
        extensionManifest.setArtifactId("nifi-test-nar");
        extensionManifest.setVersion("2.0.0");
        extensionManifest.setExtensions(List.of(extension));

        final RuntimeManifest runtimeManifest = new StandardRuntimeManifestBuilder()
                .addBundle(new ExtensionManifestContainer(extensionManifest, null))
                .build();
        return runtimeManifest.getBundles().getFirst().getComponentManifest();
    }

    private void assertUseCaseFound(final List<UseCase> useCases) {
        assertEquals(1, useCases.size());

        final UseCase useCase = useCases.getFirst();
        assertEquals(USE_CASE_DESCRIPTION, useCase.getDescription());
        assertEquals(USE_CASE_CONFIGURATION, useCase.getConfiguration());
        assertEquals(USE_CASE_NOTES, useCase.getNotes());
        assertEquals(USE_CASE_KEYWORDS, useCase.getKeywords());
    }
}
