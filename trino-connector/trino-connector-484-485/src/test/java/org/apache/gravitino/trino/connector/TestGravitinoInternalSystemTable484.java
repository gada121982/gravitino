/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.trino.connector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.RecordCursor;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SystemTable;
import io.trino.spi.predicate.TupleDomain;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorMetadata;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorMetadataAdapter;
import org.junit.jupiter.api.Test;

class TestGravitinoInternalSystemTable484 {

  private static final SchemaTableName FILES = new SchemaTableName("s1", "t$files");

  @Test
  void testGetSystemTableWrapsTheInternalTable() {
    ConnectorMetadata internalMetadata = mock(ConnectorMetadata.class);
    ConnectorSession session = mock(ConnectorSession.class);
    SystemTable internalTable = mock(SystemTable.class);
    when(internalMetadata.getSystemTable(session, FILES)).thenReturn(Optional.of(internalTable));

    Optional<SystemTable> table = createMetadata(internalMetadata).getSystemTable(session, FILES);

    assertThat(table).get().isInstanceOf(GravitinoInternalSystemTable.class);
  }

  @Test
  void testGetSystemTableKeepsAMissingTableMissing() {
    ConnectorMetadata internalMetadata = mock(ConnectorMetadata.class);
    ConnectorSession session = mock(ConnectorSession.class);
    when(internalMetadata.getSystemTable(session, FILES)).thenReturn(Optional.empty());

    assertThat(createMetadata(internalMetadata).getSystemTable(session, FILES)).isEmpty();
  }

  @Test
  void testSplitsAreWrappedAndTheDynamicFilterIsPassedOn() {
    ConnectorSession session = mock(ConnectorSession.class);
    SystemTable internalTable = mock(SystemTable.class);
    ConnectorSplitSource internalSource = mock(ConnectorSplitSource.class);
    ConnectorSplit internalSplit = mock(ConnectorSplit.class);
    TupleDomain<ColumnHandle> constraint = TupleDomain.all();
    DynamicFilterSnapshot snapshot = new DynamicFilterSnapshot(TupleDomain.all(), true);
    when(internalTable.splitSource(session, constraint)).thenReturn(Optional.of(internalSource));
    when(internalSource.getNextBatch(10, snapshot))
        .thenReturn(CompletableFuture.completedFuture(List.of(internalSplit)));

    ConnectorSplitSource source =
        new GravitinoInternalSystemTable(internalTable).splitSource(session, constraint).get();
    List<ConnectorSplit> splits = source.getNextBatch(10, snapshot).join();

    assertThat(splits).singleElement().isInstanceOf(GravitinoSplit.class);
    assertThat(GravitinoHandle.unWrap(splits.get(0))).isSameAs(internalSplit);
    verify(internalSource).getNextBatch(10, snapshot);
  }

  @Test
  void testATableWithoutASplitSourceHasNone() {
    ConnectorSession session = mock(ConnectorSession.class);
    SystemTable internalTable = mock(SystemTable.class);
    when(internalTable.splitSource(any(), any())).thenReturn(Optional.empty());

    assertThat(
            new GravitinoInternalSystemTable(internalTable)
                .splitSource(session, TupleDomain.all()))
        .isEmpty();
  }

  @Test
  void testCredentialsAreWrapped() {
    ConnectorSession session = mock(ConnectorSession.class);
    SystemTable internalTable = mock(SystemTable.class);
    ConnectorTableCredentials credentials = mock(ConnectorTableCredentials.class);
    when(internalTable.getTableCredentials(session)).thenReturn(Optional.of(credentials));

    Optional<ConnectorTableCredentials> wrapped =
        new GravitinoInternalSystemTable(internalTable).getTableCredentials(session);

    assertThat(wrapped).get().isInstanceOf(GravitinoTableCredentials.class);
    assertThat(GravitinoHandle.unWrap(wrapped.get())).isSameAs(credentials);
  }

  @Test
  void testCursorIsDelegated() {
    ConnectorSession session = mock(ConnectorSession.class);
    ConnectorTransactionHandle transaction = mock(ConnectorTransactionHandle.class);
    ConnectorSplit split = mock(ConnectorSplit.class);
    SystemTable internalTable = mock(SystemTable.class);
    RecordCursor cursor = mock(RecordCursor.class);
    when(internalTable.cursor(transaction, session, TupleDomain.all(), Set.of(0), split, null))
        .thenReturn(cursor);

    assertThat(
            new GravitinoInternalSystemTable(internalTable)
                .cursor(transaction, session, TupleDomain.all(), Set.of(0), split, null))
        .isSameAs(cursor);
  }

  @Test
  void testPageSourceOfASystemTableKeepsTheSystemHandles() {
    ConnectorPageSourceProvider internalProvider = mock(ConnectorPageSourceProvider.class);
    ConnectorSession session = mock(ConnectorSession.class);
    ConnectorTransactionHandle transaction = mock(ConnectorTransactionHandle.class);
    ConnectorSplit split = mock(ConnectorSplit.class);
    ConnectorTableCredentials credentials = mock(ConnectorTableCredentials.class);
    ConnectorTableHandle systemTable = mock(ConnectorTableHandle.class);
    ColumnHandle systemColumn = mock(ColumnHandle.class);
    DynamicFilter dynamicFilter = mock(DynamicFilter.class);
    ConnectorPageSource pageSource = mock(ConnectorPageSource.class);
    when(internalProvider.createPageSource(
            eq(transaction),
            eq(session),
            eq(split),
            eq(systemTable),
            eq(Optional.of(credentials)),
            eq(List.of(systemColumn)),
            eq(dynamicFilter),
            any()))
        .thenReturn(pageSource);

    ConnectorPageSource result =
        new GravitinoDataSourceProvider(internalProvider)
            .createPageSource(
                new GravitinoTransactionHandle(transaction),
                session,
                new GravitinoSplitManager482.GravitinoSplit482(split),
                systemTable,
                Optional.of(new GravitinoTableCredentials(credentials)),
                List.of(systemColumn),
                dynamicFilter,
                mock(MemoryContext.class));

    assertThat(result).isSameAs(pageSource);
  }

  private GravitinoMetadata484 createMetadata(ConnectorMetadata internalMetadata) {
    return new GravitinoMetadata484(
        mock(CatalogConnectorMetadata.class),
        mock(CatalogConnectorMetadataAdapter.class),
        internalMetadata);
  }
}
