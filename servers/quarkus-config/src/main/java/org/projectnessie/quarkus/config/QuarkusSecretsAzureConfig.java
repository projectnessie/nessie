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
package org.projectnessie.quarkus.config;

import java.util.Optional;

/**
 * Azure Key Vault configuration, used when {@code nessie.secrets.type} is set to {@code AZURE}.
 *
 * <p>Nessie authenticates against Azure Key Vault using Azure's {@code DefaultAzureCredential},
 * which picks up credentials from the environment, for example via the {@code AZURE_CLIENT_ID},
 * {@code AZURE_TENANT_ID} and {@code AZURE_CLIENT_SECRET} environment variables, workload identity
 * or managed identity.
 */
public interface QuarkusSecretsAzureConfig {
  /**
   * The URL of the Azure Key Vault, for example {@code https://my-vault.vault.azure.net/}. Required
   * when using Azure Key Vault.
   */
  Optional<String> endpoint();

  /**
   * Disables the verification that the resource of an authentication challenge matches the domain
   * of the Key Vault URL. Defaults to {@code false}. Only for testing against Key Vault emulators,
   * never enable this in production.
   */
  Optional<Boolean> disableChallengeResourceVerification();
}
