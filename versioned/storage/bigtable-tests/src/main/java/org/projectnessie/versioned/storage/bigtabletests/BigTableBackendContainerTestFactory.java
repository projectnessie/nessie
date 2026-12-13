/*
 * Copyright (C) 2024 Dremio
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.projectnessie.versioned.storage.bigtabletests;

import java.util.Optional;
import org.projectnessie.nessie.testing.containerspec.ContainerStarter;
import org.projectnessie.testing.floci.gcp.FlociGcpContainer;
import org.projectnessie.versioned.storage.bigtable.BigTableBackendFactory;

/** Bigtable via the floci-gcp emulator in a testcontainer. */
public class BigTableBackendContainerTestFactory extends AbstractBigTableBackendTestFactory {

  private FlociGcpContainer container;
  private String emulatorHost;
  private int emulatorPort;

  @Override
  public String getName() {
    return BigTableBackendFactory.NAME + "Container";
  }

  @Override
  public void start(Optional<String> containerNetworkId) {
    if (container != null) {
      throw new IllegalStateException("Already started");
    }

    container =
        ContainerStarter.startContainer(() -> {
          FlociGcpContainer c = new FlociGcpContainer();
          containerNetworkId.ifPresent(c::withNetworkMode);
          return c;
        });

    emulatorPort =
        containerNetworkId.isPresent()
            ? FlociGcpContainer.PORT
            : container.getMappedPort(FlociGcpContainer.PORT);
    emulatorHost =
        containerNetworkId.isPresent()
            ? container.getCurrentContainerInfo().getConfig().getHostName()
            : container.getHost();

    projectId = container.projectId();
    instanceId = "test-instance";
  }

  @Override
  public String getEmulatorHost() {
    return emulatorHost;
  }

  @Override
  public int getEmulatorPort() {
    return emulatorPort;
  }

  @Override
  public void start() {
    start(Optional.empty());
  }

  @Override
  public void stop() {
    try {
      if (container != null) {
        container.stop();
      }
    } finally {
      container = null;
    }
  }
}
