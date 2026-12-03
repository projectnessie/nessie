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

import static java.lang.String.format;

import com.azure.core.credential.AccessToken;
import com.azure.core.http.HttpPipelineCallContext;
import com.azure.core.http.HttpPipelineNextPolicy;
import com.azure.core.http.HttpResponse;
import com.azure.core.http.policy.HttpPipelinePolicy;
import com.azure.security.keyvault.secrets.SecretAsyncClient;
import com.azure.security.keyvault.secrets.SecretClientBuilder;
import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import org.projectnessie.catalog.secrets.BasicCredentials;
import org.projectnessie.catalog.secrets.KeySecret;
import org.projectnessie.catalog.secrets.Secret;
import org.projectnessie.catalog.secrets.SecretType;
import org.projectnessie.catalog.secrets.TokenSecret;
import org.projectnessie.nessie.testing.containerspec.ContainerStarter;
import org.projectnessie.quarkus.config.QuarkusSecretsConfig.ExternalSecretsManagerType;
import org.projectnessie.testing.floci.az.FlociAzContainer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.shaded.com.google.common.collect.ImmutableMap;
import reactor.core.publisher.Mono;

public class FlociAzSecretsTestResourceLifecycleManager
    implements QuarkusTestResourceLifecycleManager {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(FlociAzSecretsTestResourceLifecycleManager.class);

  private volatile FlociAzContainer flociAz;
  private volatile SecretAsyncClient secretClient;

  /**
   * Configures a {@link SecretClientBuilder} to talk to floci-az: uses a fake access token and
   * plain HTTP, because floci-az neither validates tokens nor serves HTTPS.
   */
  public static SecretClientBuilder configureForFlociAz(SecretClientBuilder builder) {
    return builder
        .credential(request ->
            Mono.just(
                new AccessToken("fake-token", OffsetDateTime.now(ZoneOffset.UTC).plusHours(1))))
        .addPolicy(new ForceHttpPolicy());
  }

  @Override
  public Map<String, String> start() {
    flociAz =
        ContainerStarter.startContainer(() ->
            new FlociAzContainer()
                .withLogConsumer(
                    c -> LOGGER.info("[FLOCI-AZ] {}", c.getUtf8StringWithoutLineEnding())));

    String vaultUrl =
        format("https://%s/%s-keyvault", flociAz.endpointHostPort(), flociAz.account());

    secretClient =
        configureForFlociAz(new SecretClientBuilder().vaultUrl(vaultUrl))
            .disableChallengeResourceVerification()
            .buildAsyncClient();

    return ImmutableMap.<String, String>builder()
        .put("nessie.secrets.type", ExternalSecretsManagerType.AZURE)
        .put("nessie.secrets.azure.endpoint", vaultUrl)
        .put("nessie.secrets.azure.disable-challenge-resource-verification", "true")
        .build();
  }

  @Override
  public void stop() {
    secretClient = null;
    if (flociAz != null) {
      try {
        flociAz.stop();
      } finally {
        flociAz = null;
      }
    }
  }

  void updateSecrets(Map<String, Secret> secrets, Map<String, SecretType> secretTypes) {
    secrets.forEach((sec, secret) -> {
      String string;
      if (secret instanceof KeySecret key) {
        string = key.key();
      } else if (secret instanceof BasicCredentials basic) {
        string = format("{\"name\": \"%s\", \"secret\": \"%s\"}", basic.name(), basic.secret());
      } else if (secret instanceof TokenSecret token) {
        string =
            token.expiresAt().isPresent()
                ? format(
                    "{\"token\": \"%s\", \"expiresAt\": \"%s\"}",
                    token.token(), token.expiresAt().get())
                : format("{\"token\": \"%s\"}", token.token());
      } else {
        throw new RuntimeException("Unsupported secret type: " + secret);
      }

      secretClient.setSecret(sec, string).block(Duration.ofMinutes(1));
    });
  }

  @Override
  public void inject(TestInjector testInjector) {
    testInjector.injectIntoFields(
        (SecretsUpdateHandler) this::updateSecrets,
        new TestInjector.AnnotatedAndMatchesType(SecretsUpdater.class, SecretsUpdateHandler.class));
  }

  static final class ForceHttpPolicy implements HttpPipelinePolicy {
    @Override
    public Mono<HttpResponse> process(
        HttpPipelineCallContext context, HttpPipelineNextPolicy next) {
      String url = context.getHttpRequest().getUrl().toString();
      if (url.startsWith("https:")) {
        context.getHttpRequest().setUrl("http:" + url.substring("https:".length()));
      }
      return next.process();
    }
  }
}
