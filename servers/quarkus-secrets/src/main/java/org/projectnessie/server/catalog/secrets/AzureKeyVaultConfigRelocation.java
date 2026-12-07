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

import io.smallrye.config.ConfigSourceInterceptor;
import io.smallrye.config.ConfigSourceInterceptorContext;
import io.smallrye.config.ConfigValue;
import io.smallrye.config.Priorities;
import io.smallrye.config.SmallRyeConfig;
import jakarta.annotation.Priority;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Relocates the configuration properties of the former Quarkus Azure Key Vault extension ({@code
 * quarkus.azure.keyvault.secret.*}) to the Nessie configuration properties ({@code
 * nessie.secrets.azure.*}), and warns about each used deprecated property.
 *
 * <p>Configuring both a deprecated and its replacement property is rejected by {@link
 * #checkConfig(SmallRyeConfig)}, when the Azure Key Vault client is built.
 *
 * <p>Scheduled for removal in Nessie 0.112.
 */
@Priority(Priorities.LIBRARY + 300)
public class AzureKeyVaultConfigRelocation implements ConfigSourceInterceptor {
  private static final Logger LOGGER = LoggerFactory.getLogger(AzureKeyVaultConfigRelocation.class);

  static final String OLD_PREFIX = "quarkus.azure.keyvault.secret.";
  static final String NEW_PREFIX = "nessie.secrets.azure.";

  /** Maps the new property names to the deprecated property names. */
  static final Map<String, String> RELOCATIONS =
      Map.of(
          NEW_PREFIX + "endpoint",
          OLD_PREFIX + "endpoint",
          NEW_PREFIX + "disable-challenge-resource-verification",
          OLD_PREFIX + "local-configuration.disable-challenge-resource-verification");

  /** Deprecated properties without a replacement. */
  static final List<String> UNSUPPORTED =
      List.of(
          OLD_PREFIX + "local-configuration.basic-authentication.username",
          OLD_PREFIX + "local-configuration.basic-authentication.password");

  private static final Set<String> WARNED = ConcurrentHashMap.newKeySet();

  @Override
  public ConfigValue getValue(ConfigSourceInterceptorContext context, String name) {
    ConfigValue value = context.proceed(name);
    if (value == null || value.getValue() == null) {
      String deprecated = RELOCATIONS.get(name);
      if (deprecated != null) {
        ConfigValue deprecatedValue = context.proceed(deprecated);
        if (deprecatedValue != null && deprecatedValue.getValue() != null) {
          if (WARNED.add(deprecated)) {
            LOGGER.warn(
                "Configuration property '{}' is deprecated and will be removed in Nessie 0.112, use '{}' instead.",
                deprecated,
                name);
          }
          // Intentionally keep the deprecated name, checkConfig() relies on it.
          return deprecatedValue;
        }
      }
    }
    return value;
  }

  /**
   * Fails if both a deprecated property and its replacement are configured, or if a deprecated
   * property without a replacement is configured.
   */
  static void checkConfig(SmallRyeConfig config) {
    List<String> errors = new ArrayList<>();
    RELOCATIONS.forEach((name, deprecated) -> {
      ConfigValue value = config.getConfigValue(name);
      if (value.getValue() != null
          && name.equals(value.getName())
          && config.getConfigValue(deprecated).getValue() != null) {
        errors.add(
            "Both '"
                + name
                + "' and the deprecated '"
                + deprecated
                + "' are configured, remove '"
                + deprecated
                + "'.");
      }
    });
    for (String unsupported : UNSUPPORTED) {
      if (config.getConfigValue(unsupported).getValue() != null) {
        errors.add(
            "Configuration property '"
                + unsupported
                + "' is no longer supported, Nessie authenticates against Azure Key Vault using DefaultAzureCredential.");
      }
    }
    if (!errors.isEmpty()) {
      throw new IllegalStateException(
          "Invalid Azure Key Vault configuration: " + String.join(" ", errors));
    }
  }
}
