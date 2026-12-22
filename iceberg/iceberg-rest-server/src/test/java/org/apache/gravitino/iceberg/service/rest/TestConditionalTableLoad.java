/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */
package org.apache.gravitino.iceberg.service.rest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.Optional;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.iceberg.service.TableVersion;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.gravitino.iceberg.service.dispatcher.IcebergTableOperationDispatcher;
import org.apache.gravitino.iceberg.service.idempotency.IcebergIdempotencyManager;
import org.apache.gravitino.iceberg.service.metrics.IcebergMetricsManager;
import org.apache.gravitino.iceberg.service.provider.IcebergConfigProvider;
import org.apache.gravitino.iceberg.service.restriction.IcebergReadRestrictionLoader;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests conditional loads of a table with read restrictions: "not modified" must mean that both the
 * table and the restrictions of the caller are those of the response that the client holds.
 */
public class TestConditionalTableLoad {

  private static final TableIdentifier TABLE = TableIdentifier.of("db", "tbl");
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));

  private final IcebergTableOperationDispatcher dispatcher =
      mock(IcebergTableOperationDispatcher.class);
  private final IcebergReadRestrictionLoader loader = mock(IcebergReadRestrictionLoader.class);
  private IcebergTableOperations operations;
  private Optional<String> restrictions = Optional.empty();
  private Object originalServerContext;

  @BeforeEach
  void setUp() throws ReflectiveOperationException {
    originalServerContext = FieldUtils.readStaticField(serverContextHolder(), "INSTANCE", true);
    IcebergConfigProvider configProvider = mock(IcebergConfigProvider.class);
    when(configProvider.getMetalakeName()).thenReturn("metalake");
    IcebergRESTServerContext.create(configProvider, false, false, true, null);
    operations =
        new MockIcebergTableOperations(
            mock(IcebergMetricsManager.class),
            dispatcher,
            mock(IcebergIdempotencyManager.class),
            loader);
    FieldUtils.writeField(operations, "httpRequest", mock(HttpServletRequest.class), true);
    when(loader.enabled()).thenReturn(true);
    when(loader.load(any(), eq(TABLE), any()))
        .thenAnswer(
            invocation ->
                IcebergReadRestrictionLoader.Result.of(invocation.getArgument(2), restrictions));
    when(loader.etagSeed(any(), eq(TABLE), any())).thenAnswer(invocation -> restrictions);
    when(loader.preserveSnapshotFilteredFields(any(), any()))
        .thenAnswer(invocation -> invocation.getArgument(1));
    setTable("v1", true);
  }

  @AfterEach
  void restoreServerContext() throws ReflectiveOperationException {
    FieldUtils.writeStaticField(serverContextHolder(), "INSTANCE", originalServerContext, true);
  }

  @Test
  void testUnchangedTableIsNotLoaded() {
    for (String filter : new String[] {null, "filter"}) {
      restrictions = Optional.ofNullable(filter);
      String etag = load(null);
      clearInvocations(dispatcher, loader);

      Response response = respond(etag, "all");

      assertEquals(304, response.getStatus());
      assertEquals(etag, etagOf(response));
      verify(dispatcher, never()).loadTable(any(), any());
      verify(loader).etagSeed(any(), eq(TABLE), eq(SCHEMA));
    }
  }

  @Test
  void testChangedRestrictionsAreNotAnsweredAsUnchanged() {
    String unrestricted = load(null);
    restrictions = Optional.of("filter of one user");
    String first = load(null);
    restrictions = Optional.of("filter of another user");

    for (String held : new String[] {unrestricted, first, unrestricted + ", " + first}) {
      Response response = respond(held, "all");
      assertEquals(200, response.getStatus());
      assertNotEquals(unrestricted, etagOf(response));
      assertNotEquals(first, etagOf(response));
    }

    // Lifting the restrictions changes the answer as well.
    restrictions = Optional.empty();
    assertEquals(200, respond(first, "all").getStatus());
    assertEquals(304, respond(unrestricted, "all").getStatus());
  }

  @Test
  void testClientMayNameEveryRepresentationItHolds() {
    restrictions = Optional.of("filter of one user");
    String first = load(null);
    restrictions = Optional.of("filter of another user");
    String second = load(null);

    for (String held :
        new String[] {
          first + ", " + second,
          second + "," + first,
          "W/" + second,
          "\"unknown\" , W/" + second + " ,",
          second.replace("\"", "")
        }) {
      Response response = respond(held, "all");
      assertEquals(304, response.getStatus(), held);
      // The client learns which of its representations is the current one for this caller.
      assertEquals(second, etagOf(response));
    }
    for (String held : new String[] {"*", "\"", "W/", ",", "\"\"", " ", first}) {
      assertEquals(200, respond(held, "all").getStatus(), held);
    }
  }

  @Test
  void testSnapshotModesAreDifferentRepresentations() {
    String all = etagOf(respond(null, "all"));
    String refs = etagOf(respond(null, "refs"));

    assertNotEquals(all, refs);
    assertEquals(304, respond(refs, "refs").getStatus());
    assertEquals(200, respond(all, "refs").getStatus());
    assertEquals(200, respond(refs, "all").getStatus());
  }

  @Test
  void testChangedTableIsLoaded() {
    String etag = load(null);
    setTable("v2", false);
    clearInvocations(dispatcher);

    Response response = respond(etag, "all");

    assertEquals(200, response.getStatus());
    assertNotEquals(etag, etagOf(response));
    verify(dispatcher, times(1)).loadTable(any(), eq(TABLE));
  }

  @Test
  void testCompleteLoadDecidesWhenTheVersionIsUnknown() {
    restrictions = Optional.of("filter");
    String etag = load(null);
    setTable("v1", false);
    clearInvocations(dispatcher, loader);

    assertEquals(304, respond(etag, "all").getStatus());

    verify(dispatcher, times(1)).loadTable(any(), eq(TABLE));
    verify(loader, never()).etagSeed(any(), any(), any());
  }

  @Test
  void testRestrictionsThatCannotBeResolvedFailTheRequest() {
    String etag = load(null);
    when(loader.etagSeed(any(), eq(TABLE), any()))
        .thenThrow(new IllegalArgumentException("Cannot apply read restrictions"));
    assertEquals(400, respond(etag, "all").getStatus());

    doThrow(new IllegalStateException("store unavailable"))
        .when(loader)
        .etagSeed(any(), eq(TABLE), any());
    assertEquals(500, respond(etag, "all").getStatus());
  }

  @Test
  void testCatalogThatKnowsTheMetadataLocationDecidesOnlyWithoutRestrictions() {
    String etag = load(null);
    when(dispatcher.getTableMetadataLocation(any(), eq(TABLE)))
        .thenReturn(Optional.of(metadataLocation("v1")));
    when(dispatcher.getUnchangedTableVersion(any(), eq(TABLE))).thenReturn(Optional.empty());
    clearInvocations(dispatcher);

    assertEquals(304, respond(etag, "all").getStatus());
    verify(dispatcher, never()).getTableMetadataLocation(any(), any());
    verify(dispatcher, times(1)).loadTable(any(), eq(TABLE));

    when(loader.enabled()).thenReturn(false);
    assertEquals(304, respond(etag, "all").getStatus());
    verify(dispatcher, times(1)).getTableMetadataLocation(any(), eq(TABLE));
    verify(dispatcher, times(1)).loadTable(any(), eq(TABLE));
  }

  private static Class<?> serverContextHolder() throws ClassNotFoundException {
    return Class.forName(IcebergRESTServerContext.class.getName() + "$InstanceHolder");
  }

  private String load(String ifNoneMatch) {
    Response response = respond(ifNoneMatch, "all");
    assertEquals(200, response.getStatus());
    return etagOf(response);
  }

  private Response respond(String ifNoneMatch, String snapshots) {
    return operations.loadTable("catalog/", "db", "tbl", snapshots, null, ifNoneMatch);
  }

  private static String etagOf(Response response) {
    return "\"" + response.getEntityTag().getValue() + "\"";
  }

  private static String metadataLocation(String version) {
    return "s3://bucket/db/tbl/metadata/" + version + ".metadata.json";
  }

  /** Commits a version of the table that the catalog can or cannot confirm without a load. */
  private void setTable(String version, boolean confirmed) {
    TableMetadata metadata =
        TableMetadataParser.fromJson(
            metadataLocation(version),
            TableMetadataParser.toJson(
                TableMetadata.newTableMetadata(
                    SCHEMA,
                    PartitionSpec.unpartitioned(),
                    SortOrder.unsorted(),
                    "s3://bucket/db/tbl",
                    Collections.emptyMap())));
    when(dispatcher.loadTable(any(), eq(TABLE)))
        .thenReturn(LoadTableResponse.builder().withTableMetadata(metadata).build());
    when(dispatcher.getUnchangedTableVersion(any(), eq(TABLE)))
        .thenReturn(
            confirmed
                ? Optional.of(new TableVersion(metadataLocation(version), SCHEMA))
                : Optional.empty());
  }
}
