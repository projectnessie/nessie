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
package org.projectnessie.server.secrets;

import com.azure.security.keyvault.secrets.SecretClientBuilder;
import jakarta.inject.Singleton;
import org.projectnessie.server.catalog.secrets.AzureSecretClientBuilderCustomizer;

/**
 * Lets the Azure Key Vault client built by Nessie talk to floci-az, see {@link TestSecretsAzure}.
 */
@Singleton
public class FlociAzSecretClientBuilderCustomizer implements AzureSecretClientBuilderCustomizer {
  @Override
  public void customize(SecretClientBuilder builder) {
    FlociAzSecretsTestResourceLifecycleManager.configureForFlociAz(builder);
  }
}
