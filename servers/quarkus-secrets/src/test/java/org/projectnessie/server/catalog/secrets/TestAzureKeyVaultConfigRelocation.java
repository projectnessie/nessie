/*
 * Copyright (C) 2026 Dremio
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
package org.projectnessie.server.catalog.secrets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import java.util.Map;
import org.junit.jupiter.api.Test;

public class TestAzureKeyVaultConfigRelocation {
  static final String ENDPOINT = "nessie.secrets.azure.endpoint";
  static final String OLD_ENDPOINT = "quarkus.azure.keyvault.secret.endpoint";
  static final String DISABLE_CRV = "nessie.secrets.azure.disable-challenge-resource-verification";
  static final String OLD_DISABLE_CRV =
      "quarkus.azure.keyvault.secret.local-configuration.disable-challenge-resource-verification";

  static SmallRyeConfig config(Map<String, String> properties) {
    return new SmallRyeConfigBuilder()
        .withInterceptors(new AzureKeyVaultConfigRelocation())
        .withSources(new PropertiesConfigSource(properties, "test", 100))
        .build();
  }

  @Test
  public void nothingConfigured() {
    SmallRyeConfig config = config(Map.of());
    assertThat(config.getOptionalValue(ENDPOINT, String.class)).isEmpty();
    assertThat(config.getOptionalValue(DISABLE_CRV, Boolean.class)).isEmpty();
    AzureKeyVaultConfigRelocation.checkConfig(config);
  }

  @Test
  public void newProperties() {
    SmallRyeConfig config = config(Map.of(ENDPOINT, "https://new/", DISABLE_CRV, "true"));
    assertThat(config.getOptionalValue(ENDPOINT, String.class)).contains("https://new/");
    assertThat(config.getOptionalValue(DISABLE_CRV, Boolean.class)).contains(true);
    AzureKeyVaultConfigRelocation.checkConfig(config);
  }

  @Test
  public void deprecatedProperties() {
    SmallRyeConfig config = config(Map.of(OLD_ENDPOINT, "https://old/", OLD_DISABLE_CRV, "true"));
    assertThat(config.getOptionalValue(ENDPOINT, String.class)).contains("https://old/");
    assertThat(config.getOptionalValue(DISABLE_CRV, Boolean.class)).contains(true);
    AzureKeyVaultConfigRelocation.checkConfig(config);
  }

  @Test
  public void deprecatedAndNewProperties() {
    SmallRyeConfig config = config(Map.of(ENDPOINT, "https://new/", OLD_ENDPOINT, "https://old/"));
    assertThat(config.getOptionalValue(ENDPOINT, String.class)).contains("https://new/");
    assertThatThrownBy(() -> AzureKeyVaultConfigRelocation.checkConfig(config))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Both '" + ENDPOINT + "' and the deprecated '" + OLD_ENDPOINT);
  }

  @Test
  public void unsupportedProperties() {
    SmallRyeConfig config =
        config(
            Map.of(
                "quarkus.azure.keyvault.secret.local-configuration.basic-authentication.username",
                "user"));
    assertThatThrownBy(() -> AzureKeyVaultConfigRelocation.checkConfig(config))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("basic-authentication.username' is no longer supported");
  }
}
