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
package org.projectnessie.server.catalog.s3;

import static io.restassured.RestAssured.given;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.iceberg.rest.RESTCatalogProperties.REMOTE_SIGNING_CONFIG;
import static org.apache.iceberg.rest.RESTCatalogProperties.REMOTE_SIGNING_ENDPOINT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.projectnessie.server.catalog.IcebergCatalogTestCommon.WAREHOUSE_NAME;
import static org.projectnessie.server.catalog.ObjectStorageMockTestResourceLifecycleManager.BUCKET;
import static org.projectnessie.server.catalog.ObjectStorageMockTestResourceLifecycleManager.S3_WAREHOUSE_LOCATION;

import com.google.common.collect.ImmutableMap;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.quarkus.vertx.http.HttpServer;
import io.restassured.http.ContentType;
import jakarta.inject.Inject;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Stream;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.ResourcePaths;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.projectnessie.catalog.files.api.ObjectIO;
import org.projectnessie.catalog.formats.iceberg.meta.IcebergJson;
import org.projectnessie.catalog.formats.iceberg.rest.IcebergCreateTableResponse;
import org.projectnessie.objectstoragemock.sts.ImmutableAssumeRoleResult;
import org.projectnessie.objectstoragemock.sts.ImmutableCredentials;
import org.projectnessie.objectstoragemock.sts.ImmutableRoleUser;
import org.projectnessie.server.catalog.ObjectStorageMockTestResourceLifecycleManager.AssumeRoleHandlerHolder;
import org.projectnessie.server.catalog.S3UnitTestProfiles;
import org.projectnessie.storage.uri.StorageUri;

@QuarkusTest
@TestProfile(TestDefaultTableLocations.Profile.class)
public class TestDefaultTableLocations {
  @Inject HttpServer httpServer;
  @Inject ObjectIO objectIO;

  @SuppressWarnings("unused") // Injected by the object-storage test resource
  private AssumeRoleHandlerHolder assumeRoleHandler;

  static Stream<Arguments> tableLocations() {
    return Stream.of(
            new String[] {"table.name", "table.name"},
            new String[] {"part/name", "part%2Fname"},
            new String[] {"/name", "%2Fname"},
            new String[] {"s3://example/path", "s3%3A%2F%2Fexample%2Fpath"},
            new String[] {"..", "%2E."},
            new String[] {"part%2Fname", "part%252Fname"})
        .flatMap(element ->
            Stream.of(false, true)
                .flatMap(staged ->
                    Stream.of(Mode.values())
                        // Vert.x removes the '..' table-name segment from modern signer
                        // URLs.
                        .filter(mode -> mode != Mode.MODERN_SIGNING || !element[0].equals(".."))
                        .map(mode -> Arguments.of(element[0], element[1], staged, mode))));
  }

  @ParameterizedTest
  @MethodSource("tableLocations")
  void defaultTableLocation(String element, String encoded, boolean staged, Mode mode)
      throws Exception {
    boolean remoteSigning = mode != Mode.VENDED_CREDENTIALS;
    String delegation = remoteSigning ? "remote-signing" : "vended-credentials";
    ConcurrentLinkedQueue<String> policies = new ConcurrentLinkedQueue<>();
    assumeRoleHandler.set(
        (action, version, roleArn, roleSessionName, policy, duration, externalId, serialNumber) -> {
          policies.add(policy);
          return ImmutableAssumeRoleResult.builder()
              .sourceIdentity("test")
              .assumedRoleUser(
                  ImmutableRoleUser.builder().arn("arn").assumedRoleId("test-role").build())
              .credentials(
                  ImmutableCredentials.builder()
                      .accessKeyId("test-access-key")
                      .secretAccessKey("test-secret-key")
                      .sessionToken("test-session-token")
                      .expiration(Instant.now().plus(1, ChronoUnit.HOURS))
                      .build())
              .build();
        });

    String group = "locations_" + UUID.randomUUID();
    String namespace = group + '\u001f' + element;
    String base = httpServer.getLocalBaseUri().resolve("/iceberg/v1/main/").toString();
    for (List<String> levels : List.of(List.of(group), List.of(group, element))) {
      given()
          .contentType(ContentType.JSON)
          .body(IcebergJson.objectMapper().writeValueAsString(Map.of("namespace", levels)))
          .post(base + "namespaces")
          .then()
          .statusCode(200);
    }

    String unrelated = "s3://" + BUCKET + "/unrelated/" + group + "/data.txt";
    byte[] data = "table data".getBytes(UTF_8);
    try (OutputStream output = objectIO.writeObject(StorageUri.of(unrelated))) {
      output.write(data);
    }

    String json =
        given()
            .contentType(ContentType.JSON)
            .header("X-Iceberg-Access-Delegation", delegation)
            .body(
                IcebergJson.objectMapper()
                    .writeValueAsString(
                        Map.of(
                            "name", element,
                            "stage-create", staged,
                            "schema",
                                Map.of(
                                    "type",
                                    "struct",
                                    "schema-id",
                                    0,
                                    "fields",
                                    List.of(
                                        Map.of(
                                            "id",
                                            1,
                                            "name",
                                            "id",
                                            "required",
                                            true,
                                            "type",
                                            "long"))))))
            .post(base + "namespaces/{namespace}/tables", namespace)
            .then()
            .statusCode(200)
            .extract()
            .asString();
    IcebergCreateTableResponse response =
        IcebergJson.objectMapper().readValue(json, IcebergCreateTableResponse.class);
    String location = response.metadata().location();
    String expected = S3_WAREHOUSE_LOCATION + "/" + group + "/" + encoded + "/" + encoded + "_";
    assertThat(location).startsWith(expected);
    assertThat(UUID.fromString(location.substring(expected.length()))).isNotNull();
    if (staged) {
      assertThat(response.metadataLocation()).isNull();
    } else {
      assertThat(response.metadataLocation()).startsWith(location + "/metadata/");
      try (InputStream input = objectIO.readObject(StorageUri.of(response.metadataLocation()))) {
        assertThat(IcebergJson.objectMapper().readTree(input).get("location").asString())
            .isEqualTo(location);
      }
    }

    // Exercise the returned client configuration, including its literal object-key spelling.
    String dataLocation = location + "/data/file.txt";
    Map<String, String> clientConfig = new HashMap<>(response.config());
    clientConfig.put("uri", httpServer.getLocalBaseUri().resolve("/iceberg/").toString());
    String signerEndpoint = null;
    Map<String, String> signerProperties = Map.of();
    if (mode == Mode.LEGACY_SIGNING) {
      signerEndpoint = response.config().get("s3.signer.endpoint");
      clientConfig.put("signer.endpoint", signerEndpoint);
    } else if (mode == Mode.MODERN_SIGNING) {
      // Reproduce RESTCatalog's table-scoped setup using the existing creation response.
      signerEndpoint =
          ResourcePaths.forCatalogProperties(Map.of("prefix", "main"))
              .remoteSign(TableIdentifier.of(Namespace.of(group, element), element));
      var remoteSigningConfig = response.remoteSigningConfig();
      assertThat(remoteSigningConfig).isNotNull();
      signerProperties = remoteSigningConfig.properties();
      clientConfig.put(REMOTE_SIGNING_ENDPOINT, signerEndpoint);
      clientConfig.put(
          REMOTE_SIGNING_CONFIG,
          IcebergJson.objectMapper().writeValueAsString(remoteSigningConfig));
    }
    try (S3FileIO fileIO = new S3FileIO()) {
      fileIO.initialize(clientConfig);
      try (OutputStream output = fileIO.newOutputFile(dataLocation).createOrOverwrite()) {
        output.write(data);
      }
      try (InputStream input = fileIO.newInputFile(dataLocation).newStream()) {
        assertThat(input.readAllBytes()).isEqualTo(data);
      }
    }
    try (InputStream input = objectIO.readObject(StorageUri.of(dataLocation))) {
      assertThat(input.readAllBytes()).isEqualTo(data);
    }

    if (remoteSigning) {
      assertThat(policies).isEmpty();
      assertThat(signerEndpoint).isNotNull();
      String endpoint =
          httpServer.getLocalBaseUri().resolve("/iceberg/").resolve(signerEndpoint).toString();
      String unrelatedHttpUri =
          URI.create(response.config().get("s3.endpoint"))
              .resolve("/" + BUCKET + "/unrelated/" + group + "/data.txt")
              .toString();
      given()
          .contentType(ContentType.JSON)
          .body(
              IcebergJson.objectMapper()
                  .writeValueAsString(
                      Map.of(
                          "method",
                          "GET",
                          "region",
                          "us-east-1",
                          "uri",
                          unrelatedHttpUri,
                          "headers",
                          Map.of(),
                          "properties",
                          signerProperties)))
          .urlEncodingEnabled(false) // The endpoint is already URL-encoded.
          .post(endpoint)
          .then()
          .statusCode(403);
    } else {
      assertThat(response.config()).containsEntry("s3.session-token", "test-session-token");
      String key = StorageUri.of(location).pathWithoutLeadingTrailingSlash();
      assertThat(policies)
          .isNotEmpty()
          .allSatisfy(policy ->
              assertThat(policy)
                  .contains("arn:aws:s3:::" + BUCKET + "/" + key + "/*")
                  .doesNotContain("/unrelated/"));
      assertThat(response.storageCredentials())
          .anySatisfy(credential -> assertThat(credential.prefix()).isEqualTo(location));
    }
  }

  /**
   * A table name that decodes to a {@code ..} path segment (e.g. {@code part/../name}) or contains
   * a backslash can no longer be addressed via the Iceberg REST API: Quarkus 3.40.2.1 (fixing
   * CVE-2026-121844 / CVE-2026-121840) rejects such "ambiguous" request paths with HTTP 400 before
   * routing. See also the {@code part/../name} case removed from {@link #tableLocations()}.
   */
  @Test
  void rejectsAmbiguousTableName() {
    String base = httpServer.getLocalBaseUri().resolve("/iceberg/v1/main/").toString();
    // "part/../name" decodes to a ".." path segment, "a\b" contains a backslash.
    for (String tableName : List.of("part/../name", "a\\b")) {
      given()
          .get(base + "namespaces/{namespace}/tables/{table}", "some_namespace", tableName)
          .then()
          .statusCode(400);
    }
  }

  enum Mode {
    LEGACY_SIGNING,
    MODERN_SIGNING,
    VENDED_CREDENTIALS
  }

  public static class Profile extends S3UnitTestProfiles.S3UnitTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return ImmutableMap.<String, String>builder()
          .putAll(super.getConfigOverrides())
          .put("nessie.catalog.default-warehouse", WAREHOUSE_NAME)
          .put("nessie.catalog.service.s3.default-options.client-iam.enabled", "true")
          .put("nessie.catalog.service.s3.default-options.client-iam.assume-role", "test-role")
          .build();
    }
  }
}
