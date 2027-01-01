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
package org.projectnessie.catalog.service.impl;

import static java.util.Arrays.asList;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.InstanceOfAssertFactories.STRING;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.projectnessie.api.v2.params.ParsedReference.parsedReference;
import static org.projectnessie.catalog.formats.iceberg.meta.IcebergTableMetadata.STAGED_PROPERTY;
import static org.projectnessie.catalog.formats.iceberg.nessie.CatalogOps.CATALOG_UPDATE_MULTIPLE;
import static org.projectnessie.catalog.formats.iceberg.rest.IcebergMetadataUpdate.AddSchema.addSchema;
import static org.projectnessie.catalog.formats.iceberg.rest.IcebergMetadataUpdate.AddViewVersion.addViewVersion;
import static org.projectnessie.catalog.formats.iceberg.rest.IcebergMetadataUpdate.AssignUUID.assignUUID;
import static org.projectnessie.catalog.formats.iceberg.rest.IcebergMetadataUpdate.SetCurrentSchema.setCurrentSchema;
import static org.projectnessie.catalog.formats.iceberg.rest.IcebergMetadataUpdate.SetCurrentViewVersion.setCurrentViewVersion;
import static org.projectnessie.catalog.formats.iceberg.rest.IcebergMetadataUpdate.SetDefaultSortOrder.setDefaultSortOrder;
import static org.projectnessie.catalog.formats.iceberg.rest.IcebergMetadataUpdate.SetProperties.setProperties;
import static org.projectnessie.catalog.formats.iceberg.rest.IcebergMetadataUpdate.UpgradeFormatVersion.upgradeFormatVersion;
import static org.projectnessie.catalog.formats.iceberg.rest.IcebergUpdateRequirement.AssertCreate.assertTableDoesNotExist;
import static org.projectnessie.catalog.service.api.SnapshotReqParams.forSnapshotHttpReq;
import static org.projectnessie.model.CommitMeta.fromMessage;
import static org.projectnessie.model.Content.Type.ICEBERG_TABLE;
import static org.projectnessie.model.Content.Type.ICEBERG_VIEW;
import static org.projectnessie.services.authz.ApiContext.apiContext;
import static org.projectnessie.services.authz.Check.CheckType.COMMIT_CHANGE_AGAINST_REFERENCE;
import static org.projectnessie.services.authz.Check.CheckType.READ_ENTITY_VALUE;
import static org.projectnessie.services.authz.Check.CheckType.UPDATE_ENTITY;
import static org.projectnessie.services.authz.Check.CheckType.VIEW_REFERENCE;
import static org.projectnessie.versioned.RequestMeta.API_READ;
import static org.projectnessie.versioned.RequestMeta.API_WRITE;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.assertj.core.api.AbstractThrowableAssert;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.projectnessie.api.v2.params.ParsedReference;
import org.projectnessie.catalog.formats.iceberg.fixtures.IcebergFixtures;
import org.projectnessie.catalog.formats.iceberg.meta.IcebergJson;
import org.projectnessie.catalog.formats.iceberg.meta.IcebergSchema;
import org.projectnessie.catalog.formats.iceberg.meta.IcebergTableMetadata;
import org.projectnessie.catalog.formats.iceberg.nessie.NessieModelIceberg;
import org.projectnessie.catalog.formats.iceberg.rest.IcebergCatalogOperation;
import org.projectnessie.catalog.formats.iceberg.rest.IcebergMetadataUpdate;
import org.projectnessie.catalog.formats.iceberg.rest.ImmutableAssertCurrentSchemaId;
import org.projectnessie.catalog.formats.iceberg.rest.ImmutableSetLocation;
import org.projectnessie.catalog.model.snapshot.NessieTableSnapshot;
import org.projectnessie.catalog.service.api.CatalogCommit;
import org.projectnessie.catalog.service.api.CatalogService;
import org.projectnessie.catalog.service.api.SnapshotReqParams;
import org.projectnessie.catalog.service.api.SnapshotResponse;
import org.projectnessie.catalog.service.config.ImmutableWarehouseConfig;
import org.projectnessie.error.NessieReferenceConflictException;
import org.projectnessie.model.Branch;
import org.projectnessie.model.CommitMeta;
import org.projectnessie.model.Content;
import org.projectnessie.model.ContentKey;
import org.projectnessie.model.IcebergTable;
import org.projectnessie.model.IcebergView;
import org.projectnessie.model.Namespace;
import org.projectnessie.model.Operation;
import org.projectnessie.model.Reference;
import org.projectnessie.objectstoragemock.Bucket;
import org.projectnessie.objectstoragemock.MockObject;
import org.projectnessie.services.authz.AbstractBatchAccessChecker;
import org.projectnessie.services.authz.AccessCheckException;
import org.projectnessie.services.authz.ApiContext;
import org.projectnessie.services.authz.Check;
import org.projectnessie.services.authz.Check.CheckType;
import org.projectnessie.storage.uri.StorageUri;
import org.projectnessie.versioned.RequestMeta;
import software.amazon.awssdk.services.s3.model.S3Exception;

public class TestCatalogServiceImpl extends AbstractCatalogService {

  static Stream<Arguments> locationElements() {
    return Stream.of(
        arguments("table.name-1_2~", "table.name-1_2~"),
        arguments("part/name", "part%2Fname"),
        arguments("/name", "%2Fname"),
        arguments("s3://example/name", "s3%3A%2F%2Fexample%2Fname"),
        arguments("part/../name", "part%2F..%2Fname"),
        arguments(".", "%2E"),
        arguments("..", "%2E."),
        arguments(".name", "%2Ename"),
        arguments("part\\name", "part%5Cname"),
        arguments("part%2Fname", "part%252Fname"),
        arguments("name with space", "name%20with%20space"),
        arguments("name?#@", "name%3F%23%40"),
        arguments("café", "caf%C3%A9"));
  }

  @ParameterizedTest
  @MethodSource("locationElements")
  public void locationForEntity(String element, String encoded) {
    var warehouse = ImmutableWarehouseConfig.builder().location("s3://bucket/warehouse").build();
    ContentKey namespace = ContentKey.of("namespace");
    ContentKey key = ContentKey.of("namespace", element, "table");
    List<ContentKey> parents = List.of(namespace, key.getParent(), key);

    soft.assertThat(catalogService.locationForEntity(warehouse, key, parents, Map.of()).toString())
        .isEqualTo("s3://bucket/warehouse/namespace/" + encoded + "/table");

    // The nearest explicit namespace location is used without re-encoding it.
    ContentKey inner = ContentKey.of("namespace", "inner");
    ContentKey nestedTable = ContentKey.of("namespace", "inner", element);
    Map<ContentKey, Content> namespaces =
        Map.of(
            namespace,
            Namespace.builder()
                .elements(namespace.getElements())
                .putProperties("location", "s3://bucket/outer")
                .build(),
            inner,
            Namespace.builder()
                .elements(inner.getElements())
                .putProperties("location", "s3://bucket/inner%20location")
                .build());
    soft.assertThat(
            catalogService
                .locationForEntity(
                    warehouse, nestedTable, List.of(namespace, inner, nestedTable), namespaces)
                .toString())
        .isEqualTo("s3://bucket/inner%20location/" + encoded);

    ContentKey table = ContentKey.of("namespace", element);
    soft.assertThat(
            catalogService
                .locationForEntity(
                    warehouse,
                    table,
                    List.of(namespace, table),
                    Map.of(namespace, namespaces.get(namespace)))
                .toString())
        .isEqualTo("s3://bucket/outer/" + encoded);
  }

  /** Check that a non-modifying catalog-commit is a no-op. */
  @Test
  public void cleanupAfterNessieCommitFailure() throws Exception {
    Reference main = api.getReference().refName("main").get();
    ContentKey key1 = ContentKey.of("mytable");
    ContentKey key2 = ContentKey.of("othertable");

    AtomicReference<List<String>> storedLocations = new AtomicReference<>(new ArrayList<>());

    interceptingBucket.setUpdater((k, m) -> {
      List<String> l = storedLocations.get();
      l.add(k);
      storedLocations.set(l);
      return Optional.empty();
    });

    api.commitMultipleOperations()
        .branch((Branch) main)
        .commitMeta(fromMessage("break next commit"))
        .operation(Operation.Put.of(key1, IcebergView.of("meta", 1, 2)))
        .commitWithResponse();

    soft.assertThatThrownBy(() -> commitMultiple(main, API_WRITE, key1, key2))
        .isInstanceOf(ExecutionException.class)
        .cause()
        .isInstanceOf(RuntimeException.class)
        .hasCauseInstanceOf(NessieReferenceConflictException.class);
    soft.assertThat(storedLocations.get()).hasSize(2);
    soft.assertThat(heapStorageBucket.objects()).isEmpty();
  }

  @Test
  public void setLocationForCreate() throws Exception {
    var main = (Branch) api.getReference().refName("main").get();
    var apiContext = apiContext("Catalog", 0);
    soft.assertThatCode(() ->
            catalogService.setLocationForCreate(
                main,
                IcebergCatalogOperation.builder()
                    .key(ContentKey.of("my", "table"))
                    .type(ICEBERG_TABLE)
                    .build(),
                apiContext))
        .doesNotThrowAnyException();

    soft.assertThatCode(() ->
            catalogService.setLocationForCreate(
                main,
                IcebergCatalogOperation.builder()
                    .key(ContentKey.of("my", "table"))
                    .type(ICEBERG_TABLE)
                    .addUpdate(ImmutableSetLocation.of("s3://foo/bar", false))
                    .build(),
                apiContext))
        .doesNotThrowAnyException();

    soft.assertThatCode(() ->
            catalogService.setLocationForCreate(
                main,
                IcebergCatalogOperation.builder()
                    .key(ContentKey.of("my", "table"))
                    .type(ICEBERG_TABLE)
                    .addUpdate(ImmutableSetLocation.of("s3://" + BUCKET + "/foo/bar/baz/", false))
                    .build(),
                apiContext))
        .doesNotThrowAnyException();

    soft.assertThatIllegalArgumentException()
        .isThrownBy(() ->
            catalogService.setLocationForCreate(
                main,
                IcebergCatalogOperation.builder()
                    .key(ContentKey.of("my", "table"))
                    .type(ICEBERG_TABLE)
                    .addUpdate(ImmutableSetLocation.of("meep://" + BUCKET + "/foo/bar/baz/", false))
                    .build(),
                apiContext))
        .withMessage(
            "Location for ICEBERG_TABLE 'my.table' cannot be associated with any configured object storage location: Not an S3 URI");
  }

  @ParameterizedTest
  @MethodSource
  public void pruneCreateUpdates(
      List<IcebergMetadataUpdate> updates, List<IcebergMetadataUpdate> expected) {
    soft.assertThat(CatalogServiceImpl.pruneCreateUpdates(updates)).isEqualTo(expected);
  }

  static Stream<Arguments> pruneCreateUpdates() {
    return Stream.of(
        arguments(List.of(), List.of()),
        arguments(
            List.of(setDefaultSortOrder(42), setProperties(Map.of("foo", "bar"))),
            List.of(setDefaultSortOrder(42), setProperties(Map.of("foo", "bar")))),
        arguments(
            List.of(setProperties(Map.of("foo", "bar", STAGED_PROPERTY, "true"))),
            List.of(setProperties(Map.of("foo", "bar")))),
        arguments(List.of(setProperties(Map.of(STAGED_PROPERTY, "true"))), List.of()),
        arguments(
            List.of(
                setProperties(Map.of("foo", "bar")),
                setProperties(Map.of(STAGED_PROPERTY, "true")),
                setDefaultSortOrder(42)),
            List.of(setProperties(Map.of("foo", "bar")), setDefaultSortOrder(42))));
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  public void cleanupAfterObjectIoFailure(int after) throws Exception {
    Reference main = api.getReference().refName("main").get();
    ContentKey key1 = ContentKey.of("mytable1");
    ContentKey key2 = ContentKey.of("mytable2");
    ContentKey key3 = ContentKey.of("mytable3");
    ContentKey key4 = ContentKey.of("mytable4");

    AtomicReference<List<String>> storedLocations = new AtomicReference<>(new ArrayList<>());
    AtomicReference<List<String>> failedLocations = new AtomicReference<>(new ArrayList<>());

    interceptingBucket.setUpdater((k, m) -> {
      List<String> l = storedLocations.get();
      if (l.size() == after) {
        l = failedLocations.get();
        l.add(k);
        failedLocations.set(l);
        return Optional.of(
            new Bucket.ObjectUpdater() {
              @Override
              public Bucket.ObjectUpdater append(long position, InputStream data) {
                return this;
              }

              @Override
              public Bucket.ObjectUpdater flush() {
                return this;
              }

              @Override
              public Bucket.ObjectUpdater setContentType(String contentType) {
                return this;
              }

              @Override
              public MockObject commit() {
                throw new UnsupportedOperationException("Injected Object Storage Failure");
              }
            });
      }
      l.add(k);
      storedLocations.set(l);
      return Optional.empty();
    });

    soft.assertThatThrownBy(() -> commitMultiple(main, API_WRITE, key1, key2, key3, key4))
        .isInstanceOf(ExecutionException.class)
        .cause()
        .cause()
        .isInstanceOf(S3Exception.class);
    soft.assertThat(storedLocations.get()).hasSize(after);
    soft.assertThat(failedLocations.get()).hasSize(4 - after);
    soft.assertThat(heapStorageBucket.objects()).isEmpty();
  }

  @Test
  public void noCommitOps() throws Exception {
    Reference main = api.getReference().refName("main").get();

    ParsedReference ref =
        parsedReference(main.getName(), main.getHash(), Reference.ReferenceType.BRANCH);
    CatalogCommit commit = CatalogCommit.builder().build();

    catalogService
        .commit(
            ref,
            commit,
            CommitMeta::fromMessage,
            CATALOG_UPDATE_MULTIPLE.name(),
            apiContext("Catalog", 0))
        .toCompletableFuture()
        .get();

    Reference afterCommit = api.getReference().refName("main").get();
    soft.assertThat(afterCommit).isEqualTo(main);
  }

  private List<SnapshotResponse> commitUpdates(
      ParsedReference ref, IcebergCatalogOperation... operations) throws Exception {
    return catalogService
        .commit(
            ref,
            CatalogCommit.builder().addOperations(operations).build(),
            forSnapshotHttpReq(ref, "ICEBERG", null),
            CommitMeta::fromMessage,
            CATALOG_UPDATE_MULTIPLE.name(),
            apiContext("Iceberg", 1))
        .toCompletableFuture()
        .get()
        .toList();
  }

  @Test
  public void reusingCurrentSchemaDoesNotCommit() throws Exception {
    ContentKey key = ContentKey.of("mytable");
    ParsedReference ref = commitSingle(api.getDefaultBranch(), key, API_WRITE);
    Content before = api.getContent().key(key).get().get(key);
    IcebergCatalogOperation reuseSchema =
        IcebergCatalogOperation.builder()
            .key(key)
            .type(ICEBERG_TABLE)
            .addUpdates(
                addSchema(IcebergSchema.builder().schemaId(-1).build()), setCurrentSchema(-1))
            .build();

    var responses = commitUpdates(ref, reuseSchema);

    soft.assertThat(responses).extracting(SnapshotResponse::content).containsExactly(before);
    soft.assertThat(api.getDefaultBranch().getHash()).isEqualTo(ref.hashWithRelativeSpec());
    soft.assertThat(heapStorageBucket.objects()).hasSize(1);
  }

  @Test
  public void unchangedViewPropertiesDoNotCommit() throws Exception {
    ContentKey key = ContentKey.of("myview");
    var view = IcebergFixtures.viewMetadataSimple().formatVersion(1).build();
    var properties = setProperties(view.properties());
    var create =
        IcebergCatalogOperation.builder()
            .key(key)
            .type(ICEBERG_VIEW)
            .addRequirement(assertTableDoesNotExist())
            .addUpdates(
                assignUUID(view.viewUuid()),
                upgradeFormatVersion(view.formatVersion()),
                addSchema(view.schemas().get(0)),
                setCurrentSchema(-1),
                addViewVersion(view.currentVersion().withSchemaId(-1)),
                setCurrentViewVersion(-1),
                properties)
            .build();
    commitUpdates(parsedReference("main", null, Reference.ReferenceType.BRANCH), create);
    Content original = api.getContent().key(key).get().get(key);
    Branch before = api.getDefaultBranch();
    var update =
        IcebergCatalogOperation.builder().key(key).type(ICEBERG_VIEW).addUpdate(properties).build();

    var responses =
        commitUpdates(
            parsedReference("main", before.getHash(), Reference.ReferenceType.BRANCH), update);

    soft.assertThat(responses).extracting(SnapshotResponse::content).containsExactly(original);
    soft.assertThat(api.getDefaultBranch()).isEqualTo(before);
    soft.assertThat(heapStorageBucket.objects()).hasSize(1);
  }

  @Test
  public void noOpStillChecksRequirements() throws Exception {
    ContentKey key = ContentKey.of("mytable");
    ParsedReference ref = commitSingle(api.getDefaultBranch(), key, API_WRITE);
    var update =
        IcebergCatalogOperation.builder()
            .key(key)
            .type(ICEBERG_TABLE)
            .addRequirement(ImmutableAssertCurrentSchemaId.of(123))
            .build();

    soft.assertThatThrownBy(() -> commitUpdates(ref, update))
        .hasRootCauseInstanceOf(NessieReferenceConflictException.class)
        .hasStackTraceContaining("Requirement failed: current schema changed");
    soft.assertThat(api.getDefaultBranch().getHash()).isEqualTo(ref.hashWithRelativeSpec());
    soft.assertThat(heapStorageBucket.objects()).hasSize(1);
  }

  @Test
  public void mixedCommitWritesOnlyChangedTables() throws Exception {
    ContentKey unchanged = ContentKey.of("unchanged");
    ContentKey changed = ContentKey.of("changed");
    ParsedReference ref = commitMultiple(api.getDefaultBranch(), API_WRITE, unchanged, changed);
    var before = api.getContent().key(unchanged).key(changed).get();
    var noOp = IcebergCatalogOperation.builder().key(unchanged).type(ICEBERG_TABLE).build();
    var update =
        IcebergCatalogOperation.builder()
            .key(changed)
            .type(ICEBERG_TABLE)
            .addUpdate(setProperties(Map.of("name", "new")))
            .build();

    var responses = commitUpdates(ref, noOp, update);

    Branch head = api.getDefaultBranch();
    var after = api.getContent().key(unchanged).key(changed).get();
    soft.assertThat(head.getHash()).isNotEqualTo(ref.hashWithRelativeSpec());
    soft.assertThat(after.get(unchanged)).isEqualTo(before.get(unchanged));
    soft.assertThat(after.get(changed)).isNotEqualTo(before.get(changed));
    soft.assertThat(responses)
        .filteredOn(response -> response.contentKey().equals(changed))
        .singleElement()
        .satisfies(response ->
            soft.assertThat(response.nessieSnapshot().properties()).containsEntry("name", "new"));
    soft.assertThat(heapStorageBucket.objects()).hasSize(3);
    soft.assertThat(responses)
        .extracting(SnapshotResponse::content)
        .containsExactlyInAnyOrderElementsOf(after.values());
    soft.assertThat(responses).extracting(SnapshotResponse::effectiveReference).containsOnly(head);
  }

  @Test
  public void mixedCommitChecksUnchangedTableForConflicts() throws Exception {
    ContentKey first = ContentKey.of("first");
    ContentKey second = ContentKey.of("second");
    ParsedReference ref = commitMultiple(api.getDefaultBranch(), API_WRITE, first, second);
    var change = setProperties(Map.of("name", "new"));
    commitUpdates(
        ref,
        IcebergCatalogOperation.builder().key(first).type(ICEBERG_TABLE).addUpdate(change).build());
    Branch head = api.getDefaultBranch();

    var noOp = IcebergCatalogOperation.builder().key(first).type(ICEBERG_TABLE).build();
    var update =
        IcebergCatalogOperation.builder().key(second).type(ICEBERG_TABLE).addUpdate(change).build();
    soft.assertThatThrownBy(() -> commitUpdates(ref, noOp, update))
        .cause()
        .hasCauseInstanceOf(NessieReferenceConflictException.class);
    soft.assertThat(api.getDefaultBranch()).isEqualTo(head);
    soft.assertThat(heapStorageBucket.objects()).hasSize(3);
  }

  /** Verifies that a single table create catalog-commit passes. */
  @Test
  public void twoTableCreates() throws Exception {
    Reference main = api.getReference().refName("main").get();
    ContentKey key1 = ContentKey.of("mytable1");
    ContentKey key2 = ContentKey.of("mytable2");

    ParsedReference committed = commitMultiple(main, API_WRITE, key1, key2);

    Reference afterCommit = api.getReference().refName("main").get();
    soft.assertThat(afterCommit)
        .isNotEqualTo(main)
        .extracting(Reference::getName, Reference::getHash)
        .containsExactly(committed.name(), committed.hashWithRelativeSpec());
  }

  @Test
  public void singleTableCreate() throws Exception {
    Reference main = api.getReference().refName("main").get();
    ContentKey key = ContentKey.of("mytable");

    ParsedReference committed = commitSingle(main, key, API_WRITE);

    Reference afterCommit = api.getReference().refName("main").get();
    soft.assertThat(afterCommit)
        .isNotEqualTo(main)
        .extracting(Reference::getName, Reference::getHash)
        .containsExactly(committed.name(), committed.hashWithRelativeSpec());

    SnapshotResponse snap =
        catalogService
            .retrieveSnapshot(
                forSnapshotHttpReq(committed, "ICEBERG", "2"),
                key,
                ICEBERG_TABLE,
                API_READ,
                apiContext("Catalog", 0))
            .toCompletableFuture()
            .get(5, MINUTES);

    soft.assertThat(snap)
        .extracting(
            SnapshotResponse::contentKey,
            SnapshotResponse::contentType,
            SnapshotResponse::effectiveReference)
        .containsExactly(key, "application/json", afterCommit);

    soft.assertThat(snap.content())
        .extracting(IcebergTable.class::cast)
        .extracting(IcebergTable::getMetadataLocation, STRING)
        .endsWith(".metadata.json");
    soft.assertThat(snap.entityObject()).containsInstanceOf(IcebergTableMetadata.class);

    IcebergTableMetadata icebergMetadataEntity =
        (IcebergTableMetadata) snap.entityObject().orElseThrow();

    IcebergTableMetadata icebergMetadata =
        NessieModelIceberg.nessieTableSnapshotToIceberg(
            (NessieTableSnapshot) snap.nessieSnapshot(),
            Optional.empty(),
            m -> m.putAll(icebergMetadataEntity.properties()));

    soft.assertThat(snap.entityObject()).contains(icebergMetadata);

    String expectedJson =
        IcebergJson.objectMapper()
            .writeValueAsString(
                IcebergTableMetadata.builder()
                    .from(icebergMetadataEntity)
                    .properties(Map.of())
                    .build());
    soft.assertThat(
            objectIO.readObject(
                StorageUri.of(((IcebergTable) snap.content()).getMetadataLocation())))
        .hasContent(expectedJson);
  }

  /**
   * Verify behavior of {@link CatalogService#retrieveSnapshot(SnapshotReqParams, ContentKey,
   * Content.Type, RequestMeta, ApiContext)} against related Nessie {@link CheckType check types}
   * for read and write intents.
   */
  @Test
  public void retrieveSnapshotAccessChecks() throws Exception {
    Reference main = api.getReference().refName("main").get();
    ContentKey key = ContentKey.of("mytable");

    ParsedReference committed = commitSingle(main, key, API_WRITE);

    AtomicReference<CheckType> failingCheckType = new AtomicReference<>();
    batchAccessCheckerFactory =
        x ->
            new AbstractBatchAccessChecker(apiContext("Nessie", 1)) {
              @Override
              public Map<Check, String> check() {
                return getChecks().stream()
                    .filter(c -> failingCheckType.get() == c.type())
                    .collect(Collectors.toMap(Function.identity(), Object::toString));
              }
            };

    List<CheckType> checks =
        asList(
            VIEW_REFERENCE,
            COMMIT_CHANGE_AGAINST_REFERENCE,
            READ_ENTITY_VALUE,
            UPDATE_ENTITY,
            null);
    for (CheckType checkType : checks) {
      boolean readFail = checkType == VIEW_REFERENCE || checkType == READ_ENTITY_VALUE;
      boolean writeFail =
          readFail || checkType == COMMIT_CHANGE_AGAINST_REFERENCE || checkType == UPDATE_ENTITY;
      failingCheckType.set(checkType);

      AbstractThrowableAssert<?, ? extends Throwable> read =
          soft.assertThatCode(() ->
                  catalogService
                      .retrieveSnapshot(
                          forSnapshotHttpReq(committed, "ICEBERG", "2"),
                          key,
                          ICEBERG_TABLE,
                          API_READ,
                          apiContext("Catalog", 0))
                      .toCompletableFuture()
                      .get(5, MINUTES))
              .describedAs("forRead with %s", checkType);
      if (readFail) {
        read.isInstanceOf(AccessCheckException.class);
      } else {
        read.doesNotThrowAnyException();
      }

      AbstractThrowableAssert<?, ? extends Throwable> write =
          soft.assertThatCode(() ->
                  catalogService
                      .retrieveSnapshot(
                          forSnapshotHttpReq(committed, "ICEBERG", "2"),
                          key,
                          ICEBERG_TABLE,
                          API_WRITE,
                          apiContext("Catalog", 0))
                      .toCompletableFuture()
                      .get(5, MINUTES))
              .describedAs("forWrite with %s", checkType);
      if (writeFail) {
        write.isInstanceOf(AccessCheckException.class);
      } else {
        write.doesNotThrowAnyException();
      }
    }
  }
}
