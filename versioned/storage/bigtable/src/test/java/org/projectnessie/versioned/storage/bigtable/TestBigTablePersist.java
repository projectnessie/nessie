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
package org.projectnessie.versioned.storage.bigtable;

import static com.google.cloud.bigtable.data.v2.models.Filters.FILTERS;
import static com.google.protobuf.ByteString.copyFromUtf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.projectnessie.versioned.storage.common.objtypes.GenericObjTypeMapper.newGenericObjType;

import com.google.api.gax.rpc.ServerStream;
import com.google.bigtable.v2.RowFilter;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.internal.RequestContext;
import com.google.cloud.bigtable.data.v2.models.Query;
import com.google.cloud.bigtable.data.v2.models.Row;
import java.util.Collections;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.projectnessie.versioned.storage.common.config.StoreConfig;
import org.projectnessie.versioned.storage.common.persist.ObjType;

@ExtendWith(MockitoExtension.class)
class TestBigTablePersist {
  @Test
  void scanUsesStoredNameForUnregisteredType(@Mock ServerStream<Row> rows) {
    BigtableDataClient client = mock(BigtableDataClient.class);
    when(client.readRows(any(Query.class))).thenReturn(rows);
    when(rows.iterator()).thenReturn(Collections.emptyIterator());
    StoreConfig storeConfig = mock(StoreConfig.class);
    when(storeConfig.repositoryId()).thenReturn("repository");
    BigTableBackend backend =
        new BigTableBackend(BigTableBackendConfig.builder().dataClient(client).build());
    BigTablePersist persist = new BigTablePersist(backend, storeConfig);
    ObjType type = newGenericObjType("unregistered_type");

    try (var objects = persist.scanAllObjects(Set.of(type))) {
      assertThat(objects.hasNext()).isFalse();
    }

    ArgumentCaptor<Query> query = ArgumentCaptor.forClass(Query.class);
    verify(client).readRows(query.capture());
    RowFilter.Condition condition =
        query
            .getValue()
            .toProto(RequestContext.create("project", "instance", ""))
            .getFilter()
            .getChain()
            .getFilters(1)
            .getCondition();
    assertThat(condition.getPredicateFilter())
        .isEqualTo(
            FILTERS
                .chain()
                .filter(FILTERS.qualifier().exactMatch(BigTableConstants.QUALIFIER_OBJ_TYPE))
                .filter(FILTERS.value().exactMatch(copyFromUtf8(type.name())))
                .toProto());
    assertThat(condition.getTrueFilter().getPassAllFilter()).isTrue();
    assertThat(condition.getFalseFilter().getBlockAllFilter()).isTrue();
  }
}
