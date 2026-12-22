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

import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.PERMISSION_DENIED;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ColumnSchema;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableSchema;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.PointerType;
import io.trino.spi.connector.SchemaTableName;
import java.util.List;
import java.util.Optional;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorMetadata;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorMetadataAdapter;
import org.apache.gravitino.trino.connector.metadata.GravitinoTable;
import org.junit.jupiter.api.Test;

public class TestGravitinoMetadataGetTableHandle {

  private static final SchemaTableName NAME = new SchemaTableName("s", "v");

  @Test
  public void testViewIsReportedAsNotSupported() {
    CatalogConnectorMetadata catalogConnectorMetadata = mock(CatalogConnectorMetadata.class);
    when(catalogConnectorMetadata.tableExists("s", "v")).thenReturn(false);
    when(catalogConnectorMetadata.viewExists("s", "v")).thenReturn(true);
    ConnectorMetadata internalMetadata = mock(ConnectorMetadata.class);
    GravitinoMetadata metadata = createMetadata(catalogConnectorMetadata, internalMetadata);

    TrinoException e =
        assertThrows(
            TrinoException.class,
            () ->
                metadata.getTableHandle(
                    mock(ConnectorSession.class), NAME, Optional.empty(), Optional.empty()));
    assertEquals(NOT_SUPPORTED.toErrorCode(), e.getErrorCode());
    assertTrue(e.getMessage().contains("is a view"));
    verify(internalMetadata, never()).getTableHandle(any(), any(), any(), any());
  }

  @Test
  public void testMissingTableAndViewReturnsNull() {
    CatalogConnectorMetadata catalogConnectorMetadata = mock(CatalogConnectorMetadata.class);
    when(catalogConnectorMetadata.tableExists("s", "v")).thenReturn(false);
    when(catalogConnectorMetadata.viewExists("s", "v")).thenReturn(false);
    GravitinoMetadata metadata =
        createMetadata(catalogConnectorMetadata, mock(ConnectorMetadata.class));

    assertNull(
        metadata.getTableHandle(
            mock(ConnectorSession.class), NAME, Optional.empty(), Optional.empty()));
  }

  @Test
  public void testExistingTableDoesNotCheckViews() {
    CatalogConnectorMetadata catalogConnectorMetadata = mock(CatalogConnectorMetadata.class);
    when(catalogConnectorMetadata.tableExists("s", "v")).thenReturn(true);
    ConnectorMetadata internalMetadata = mock(ConnectorMetadata.class);
    when(internalMetadata.getTableHandle(any(), any(), any(), any()))
        .thenReturn(mock(ConnectorTableHandle.class));
    GravitinoMetadata metadata = createMetadata(catalogConnectorMetadata, internalMetadata);

    metadata.getTableHandle(mock(ConnectorSession.class), NAME, Optional.empty(), Optional.empty());
    verify(catalogConnectorMetadata, never()).viewExists(any(), any());
  }

  @Test
  public void testTableFoundInternallyIsNotLookedUpAgain() {
    CatalogConnectorMetadata catalogConnectorMetadata = mock(CatalogConnectorMetadata.class);
    ConnectorTableHandle internalHandle = mock(ConnectorTableHandle.class);
    ConnectorMetadata internalMetadata = mock(ConnectorMetadata.class);
    when(internalMetadata.getTableHandle(any(), eq(NAME), eq(Optional.empty()), any()))
        .thenReturn(internalHandle);
    GravitinoMetadata metadata = createInternalLookup(catalogConnectorMetadata, internalMetadata);

    GravitinoTableHandle handle =
        metadata.getTableHandle(
            mock(ConnectorSession.class), NAME, Optional.empty(), Optional.empty());
    assertEquals(NAME, handle.toSchemaTableName());
    assertSame(internalHandle, handle.getInternalHandle());
    verifyNoInteractions(catalogConnectorMetadata);
  }

  @Test
  public void testTableMissingInternallyIsLookedUpInTheServer() {
    CatalogConnectorMetadata catalogConnectorMetadata = mock(CatalogConnectorMetadata.class);
    when(catalogConnectorMetadata.tableExists("s", "v")).thenReturn(false);
    when(catalogConnectorMetadata.viewExists("s", "v")).thenReturn(true);
    GravitinoMetadata metadata =
        createInternalLookup(catalogConnectorMetadata, mock(ConnectorMetadata.class));

    TrinoException e =
        assertThrows(
            TrinoException.class,
            () ->
                metadata.getTableHandle(
                    mock(ConnectorSession.class), NAME, Optional.empty(), Optional.empty()));
    assertTrue(e.getMessage().contains("is a view"));

    when(catalogConnectorMetadata.viewExists("s", "v")).thenReturn(false);
    assertNull(
        metadata.getTableHandle(
            mock(ConnectorSession.class), NAME, Optional.empty(), Optional.empty()));
  }

  @Test
  public void testFailedInternalLookupReportsTheErrorsOfTheServerFirst() {
    CatalogConnectorMetadata catalogConnectorMetadata = mock(CatalogConnectorMetadata.class);
    TrinoException forbidden = new TrinoException(PERMISSION_DENIED, "no privilege");
    TrinoException internalError = new TrinoException(GENERIC_INTERNAL_ERROR, "cannot be read");
    when(catalogConnectorMetadata.tableExists("s", "v")).thenThrow(forbidden).thenReturn(true);
    ConnectorMetadata internalMetadata = mock(ConnectorMetadata.class);
    when(internalMetadata.getTableHandle(any(), any(), any(), any())).thenThrow(internalError);
    GravitinoMetadata metadata = createInternalLookup(catalogConnectorMetadata, internalMetadata);

    for (TrinoException expected : new TrinoException[] {forbidden, internalError}) {
      TrinoException e =
          assertThrows(
              TrinoException.class,
              () ->
                  metadata.getTableHandle(
                      mock(ConnectorSession.class), NAME, Optional.empty(), Optional.empty()));
      assertSame(expected, e);
    }
  }

  @Test
  public void testOldVersionIsLookedUpInTheServer() {
    Optional<ConnectorTableVersion> version =
        Optional.of(new ConnectorTableVersion(PointerType.TARGET_ID, BIGINT, 1L));
    ConnectorMetadata internalMetadata = mock(ConnectorMetadata.class);
    when(internalMetadata.getTableHandle(any(), any(), any(), any()))
        .thenReturn(mock(ConnectorTableHandle.class));
    CatalogConnectorMetadata catalogConnectorMetadata = mock(CatalogConnectorMetadata.class);
    when(catalogConnectorMetadata.tableExists("s", "v")).thenReturn(true);
    GravitinoMetadata metadata = createInternalLookup(catalogConnectorMetadata, internalMetadata);

    GravitinoTableHandle old =
        metadata.getTableHandle(mock(ConnectorSession.class), NAME, Optional.empty(), version);
    assertFalse(old.isFoundInternally());
    verify(catalogConnectorMetadata).tableExists("s", "v");
    verify(internalMetadata, never())
        .getTableHandle(any(), any(), eq(Optional.empty()), eq(Optional.empty()));

    metadata.getTableHandle(mock(ConnectorSession.class), NAME, version, Optional.empty());
    verify(catalogConnectorMetadata, times(2)).tableExists("s", "v");
  }

  @Test
  public void testSchemaOfATableFoundInternally() {
    CatalogConnectorMetadata catalogConnectorMetadata = mock(CatalogConnectorMetadata.class);
    ConnectorTableHandle internalHandle = mock(ConnectorTableHandle.class);
    ConnectorMetadata internalMetadata = mock(ConnectorMetadata.class);
    when(internalMetadata.getTableHandle(any(), any(), any(), any())).thenReturn(internalHandle);
    when(internalMetadata.getTableSchema(any(), eq(internalHandle)))
        .thenReturn(
            new ConnectorTableSchema(
                NAME,
                List.of(
                    column("id", false),
                    column("$partition", true),
                    column("name", false),
                    column("$path", true)),
                List.of("id > 0")));
    GravitinoMetadata metadata = createInternalLookup(catalogConnectorMetadata, internalMetadata);

    ConnectorSession session = mock(ConnectorSession.class);
    ConnectorTableHandle handle =
        metadata.getTableHandle(session, NAME, Optional.empty(), Optional.empty());
    ConnectorTableSchema schema = metadata.getTableSchema(session, handle);
    assertEquals(NAME, schema.getTable());
    assertEquals(List.of(column("id", false), column("name", false)), schema.getColumns());
    assertEquals(List.of("id > 0"), schema.getCheckConstraints());
    verifyNoInteractions(catalogConnectorMetadata);
  }

  @Test
  public void testSchemaOfOtherHandlesComesFromTheServer() {
    GravitinoTable table = mock(GravitinoTable.class);
    CatalogConnectorMetadata catalogConnectorMetadata = mock(CatalogConnectorMetadata.class);
    when(catalogConnectorMetadata.getTable("s", "v")).thenReturn(table);
    ConnectorTableMetadata tableMetadata =
        new ConnectorTableMetadata(NAME, List.of(new ColumnMetadata("current", BIGINT)));
    CatalogConnectorMetadataAdapter adapter = mock(CatalogConnectorMetadataAdapter.class);
    when(adapter.looksUpTablesInternally(any())).thenReturn(true);
    when(adapter.getTableMetadata(table)).thenReturn(tableMetadata);
    ConnectorMetadata internalMetadata = mock(ConnectorMetadata.class);
    GravitinoMetadata metadata =
        new TestGravitinoMetadata(catalogConnectorMetadata, adapter, internalMetadata);

    ConnectorTableSchema schema =
        metadata.getTableSchema(
            mock(ConnectorSession.class),
            new GravitinoTableHandle("s", "v", mock(ConnectorTableHandle.class)));
    assertEquals(List.of(column("current", false)), schema.getColumns());
    verify(internalMetadata, never()).getTableSchema(any(), any());
  }

  private static ColumnSchema column(String name, boolean hidden) {
    return ColumnSchema.builder().setName(name).setType(BIGINT).setHidden(hidden).build();
  }

  private static GravitinoMetadata createMetadata(
      CatalogConnectorMetadata catalogConnectorMetadata, ConnectorMetadata internalMetadata) {
    return new TestGravitinoMetadata(
        catalogConnectorMetadata, mock(CatalogConnectorMetadataAdapter.class), internalMetadata);
  }

  private static GravitinoMetadata createInternalLookup(
      CatalogConnectorMetadata catalogConnectorMetadata, ConnectorMetadata internalMetadata) {
    CatalogConnectorMetadataAdapter adapter = mock(CatalogConnectorMetadataAdapter.class);
    when(adapter.looksUpTablesInternally(any())).thenReturn(true);
    return new TestGravitinoMetadata(catalogConnectorMetadata, adapter, internalMetadata);
  }

  private static final class TestGravitinoMetadata extends GravitinoMetadata {
    private TestGravitinoMetadata(
        CatalogConnectorMetadata catalogConnectorMetadata,
        CatalogConnectorMetadataAdapter metadataAdapter,
        ConnectorMetadata internalMetadata) {
      super(catalogConnectorMetadata, metadataAdapter, internalMetadata);
    }
  }
}
