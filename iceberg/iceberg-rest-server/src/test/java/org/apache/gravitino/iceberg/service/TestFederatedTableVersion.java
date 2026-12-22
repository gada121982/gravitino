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
package org.apache.gravitino.iceberg.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.credential.CredentialPrivilege;
import org.apache.gravitino.iceberg.common.IcebergConfig;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.auth.AuthProperties;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests how a federated catalog finds out that a table it has loaded before has not changed. */
public class TestFederatedTableVersion {

  private static final TableIdentifier TABLE = TableIdentifier.of("db", "tbl");
  private static final String LOCATION = "s3://bucket/db/tbl";
  private static final Schema FIRST_SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
  private static final Schema SECOND_SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "phone", Types.StringType.get()));

  private RemoteCatalog remote;
  private FederatedCatalogWrapper wrapper;

  @BeforeEach
  void startRemoteCatalog() throws IOException {
    remote = new RemoteCatalog();
    remote.commit("v1", FIRST_SCHEMA);
    RESTCatalog catalog = mock(RESTCatalog.class);
    when(catalog.name()).thenReturn("remote");
    when(catalog.properties())
        .thenReturn(
            ImmutableMap.of(
                CatalogProperties.URI,
                remote.uri(),
                AuthProperties.AUTH_TYPE,
                AuthProperties.AUTH_TYPE_NONE,
                "prefix",
                "warehouse"));
    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.WAREHOUSE,
                "/tmp/warehouse"));
    wrapper =
        new FederatedCatalogWrapper("local", config) {
          @Override
          public Catalog getCatalog() {
            return catalog;
          }
        };
  }

  @AfterEach
  void stopRemoteCatalog() {
    remote.server.stop(0);
  }

  @Test
  void testTableThatWasNeverLoadedIsUnknown() {
    assertUnknown(TABLE);

    load();
    assertUnknown(TableIdentifier.of("db", "other"));
    assertEquals(1, remote.requests.size(), "Nothing to compare, so nothing to ask");
  }

  @Test
  void testRemoteCatalogConfirmsUnchangedTable() {
    LoadTableResponse loaded = load();

    TableVersion version = wrapper.unchangedVersion(TABLE).orElseThrow();

    assertEquals(loaded.tableMetadata().metadataFileLocation(), version.metadataLocation());
    assertTrue(loaded.tableMetadata().schema().sameSchema(version.schema()));
    // The same resource and representation as the complete load, which the ETag belongs to.
    assertEquals(
        List.of(
            "GET /v1/warehouse/namespaces/db/tables/tbl?snapshots=all null null -> 200",
            "GET /v1/warehouse/namespaces/db/tables/tbl?snapshots=all \"lk1.v1\" client-managed"
                + " -> 304"),
        remote.requests);
  }

  @Test
  void testChangedTableIsUnknownUntilItIsLoadedAgain() {
    load();
    remote.commit("v2", SECOND_SCHEMA);
    assertUnknown(TABLE);
    assertUnknown(TABLE);

    load();
    TableVersion version = wrapper.unchangedVersion(TABLE).orElseThrow();
    assertEquals(LOCATION + "/metadata/v2.metadata.json", version.metadataLocation());
    assertTrue(SECOND_SCHEMA.sameSchema(version.schema()));
  }

  @Test
  void testRemoteCatalogDecidesForEveryRequest() {
    load();
    assertTrue(wrapper.unchangedVersion(TABLE).isPresent());

    // The permission is revoked, although the table itself has not changed.
    remote.failure = 403;
    assertUnknown(TABLE);
    assertThrows(ForbiddenException.class, this::load);

    remote.failure = 404;
    assertUnknown(TABLE);
    assertThrows(NoSuchTableException.class, this::load);

    remote.failure = 500;
    assertUnknown(TABLE);

    remote.failure = 0;
    assertTrue(wrapper.unchangedVersion(TABLE).isPresent());
  }

  @Test
  void testAnswerWithoutContentDoesNotConfirmTheVersion() {
    load();
    // The Iceberg client returns null for this answer too.
    remote.failure = 204;
    assertUnknown(TABLE);

    remote.failure = 0;
    remote.notModifiedEtag = "\"lk1.another\"";
    assertUnknown(TABLE);

    remote.notModifiedEtag = null;
    assertUnknown(TABLE);
  }

  @Test
  void testRemoteCatalogWithoutEtagsIsNotAsked() {
    remote.sendsEtags = false;
    load();

    assertUnknown(TABLE);
    assertEquals(1, remote.requests.size());
  }

  private LoadTableResponse load() {
    return wrapper.loadTable(TABLE, IcebergAccessDelegation.none(), CredentialPrivilege.READ);
  }

  private void assertUnknown(TableIdentifier table) {
    assertEquals(Optional.empty(), wrapper.unchangedVersion(table));
  }

  /** Answers for one table like Lakekeeper: the caller's permission first, then the version. */
  private static final class RemoteCatalog {
    private final HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    private final List<String> requests = Collections.synchronizedList(new ArrayList<>());
    private volatile String etag;
    private volatile String body;
    private volatile int failure;
    private volatile boolean sendsEtags = true;
    @Nullable private volatile String notModifiedEtag;

    private RemoteCatalog() throws IOException {
      server.createContext("/", this::answer);
      server.start();
    }

    private String uri() {
      return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private void commit(String version, Schema schema) {
      TableMetadata metadata =
          TableMetadata.newTableMetadata(
              schema,
              PartitionSpec.unpartitioned(),
              SortOrder.unsorted(),
              LOCATION,
              Collections.emptyMap());
      etag = "\"lk1." + version + "\"";
      notModifiedEtag = etag;
      body =
          "{\"metadata-location\":\""
              + LOCATION
              + "/metadata/"
              + version
              + ".metadata.json\",\"metadata\":"
              + TableMetadataParser.toJson(metadata)
              + ",\"config\":{}}";
    }

    private void answer(HttpExchange exchange) throws IOException {
      String ifNoneMatch = exchange.getRequestHeaders().getFirst("If-None-Match");
      String delegation = exchange.getRequestHeaders().getFirst("X-Iceberg-Access-Delegation");
      int status = 200;
      String content = body;
      String answeredEtag = sendsEtags ? etag : null;
      if (failure != 0) {
        status = failure;
        answeredEtag = null;
        content =
            "{\"error\":{\"message\":\"refused\",\"type\":\""
                + (failure == 404 ? "NoSuchTableException" : "Refused")
                + "\",\"code\":"
                + failure
                + "}}";
      } else if (etag.equals(ifNoneMatch) && "client-managed".equals(delegation)) {
        status = 304;
        answeredEtag = notModifiedEtag;
      }
      requests.add(
          String.format(
              "%s %s %s %s -> %d",
              exchange.getRequestMethod(),
              exchange.getRequestURI(),
              ifNoneMatch,
              delegation,
              status));
      if (answeredEtag != null) {
        exchange.getResponseHeaders().add("etag", answeredEtag);
      }
      exchange.getResponseHeaders().add("Content-Type", "application/json");
      if (status == 304 || status == 204) {
        exchange.sendResponseHeaders(status, -1);
      } else {
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream output = exchange.getResponseBody()) {
          output.write(bytes);
        }
      }
      exchange.close();
    }
  }
}
