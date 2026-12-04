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

import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.security.keyvault.secrets.SecretAsyncClient;
import com.azure.security.keyvault.secrets.SecretClientBuilder;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.smallrye.config.SmallRyeConfig;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import org.projectnessie.quarkus.config.QuarkusSecretsAzureConfig;
import org.projectnessie.quarkus.config.QuarkusSecretsConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class AzureSecretsClientProducer {
  private static final Logger LOGGER = LoggerFactory.getLogger(AzureSecretsClientProducer.class);

  @Produces
  @Singleton
  public SecretAsyncClient secretAsyncClient(
      QuarkusSecretsConfig secretsConfig,
      SmallRyeConfig smallRyeConfig,
      Instance<AzureSecretClientBuilderCustomizer> customizers) {
    AzureKeyVaultConfigRelocation.checkConfig(smallRyeConfig);

    QuarkusSecretsAzureConfig config = secretsConfig.azure();
    String endpoint =
        config
            .endpoint()
            .orElseThrow(() ->
                new ConfigurationException(
                    "The Azure Key Vault URL must be configured via 'nessie.secrets.azure.endpoint'."));

    SecretClientBuilder builder =
        new SecretClientBuilder()
            .vaultUrl(endpoint)
            .credential(new DefaultAzureCredentialBuilder().build());
    if (config.disableChallengeResourceVerification().orElse(false)) {
      LOGGER.warn(
          "Challenge resource verification for Azure Key Vault is disabled, which must only be used for testing.");
      builder.disableChallengeResourceVerification();
    }
    customizers.forEach(c -> c.customize(builder));
    return builder.buildAsyncClient();
  }
}
