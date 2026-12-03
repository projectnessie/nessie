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

import com.azure.security.keyvault.secrets.SecretClientBuilder;

/**
 * CDI beans implementing this interface can customize the Azure Key Vault client built by Nessie,
 * for example to use a different credential or HTTP pipeline in tests.
 */
@FunctionalInterface
public interface AzureSecretClientBuilderCustomizer {
  void customize(SecretClientBuilder builder);
}
