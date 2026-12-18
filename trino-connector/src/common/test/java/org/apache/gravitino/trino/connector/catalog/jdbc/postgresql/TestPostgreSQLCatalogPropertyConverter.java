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
package org.apache.gravitino.trino.connector.catalog.jdbc.postgresql;

import com.google.common.collect.ImmutableMap;
import io.trino.spi.TrinoException;
import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.trino.connector.metadata.GravitinoCatalog;
import org.apache.gravitino.trino.connector.metadata.TestGravitinoCatalog;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestPostgreSQLCatalogPropertyConverter {

  @Test
  @SuppressWarnings("unchecked")
  public void testBuildPostgreSqlConnectorProperties() throws Exception {
    String name = "test_catalog";
    Map<String, String> properties =
        ImmutableMap.<String, String>builder()
            .put("jdbc-url", "jdbc:postgresql://localhost:5432/test")
            .put("jdbc-user", "test")
            .put("jdbc-password", "test")
            .put("trino.bypass.join-pushdown.strategy", "EAGER")
            .put("unknown-key", "1")
            .put("trino.bypass.postgresql.unknown-key", "1")
            .build();
    Catalog mockCatalog =
        TestGravitinoCatalog.mockCatalog(
            name, "jdbc-postgresql", "test catalog", Catalog.Type.RELATIONAL, properties);
    PostgreSQLConnectorAdapter adapter = new PostgreSQLConnectorAdapter();

    Map<String, String> config =
        adapter.buildInternalConnectorConfig(
            new GravitinoCatalog("test", mockCatalog), new Credential[0]);

    // test converted properties
    Assertions.assertEquals(config.get("connection-url"), "jdbc:postgresql://localhost:5432/test");
    Assertions.assertEquals(config.get("connection-user"), "test");
    Assertions.assertEquals(config.get("connection-password"), "test");

    // test trino passing properties
    Assertions.assertEquals(config.get("join-pushdown.strategy"), "EAGER");

    // test unknown properties
    Assertions.assertNull(config.get("unknown-key"));
    Assertions.assertEquals(config.get("postgresql.unknown-key"), "1");
  }

  @Test
  public void testUnresolvedCredentialIsRefused() {
    PostgreSQLConnectorAdapter adapter = new PostgreSQLConnectorAdapter();
    // The masked placeholder, a secret reference, blank or missing: the server did not reveal it.
    Map<String, String> unresolved = new HashMap<>();
    unresolved.put("masked", "******");
    unresolved.put("urn", "urn:gravitino-secret:jdbc-password");
    unresolved.put("blank", " ");
    unresolved.put("missing", null);
    for (Map.Entry<String, String> entry : unresolved.entrySet()) {
      Map<String, String> properties = new HashMap<>();
      properties.put("jdbc-url", "jdbc:postgresql://localhost:5432/test");
      properties.put("jdbc-user", "test");
      if (entry.getValue() != null) {
        properties.put("jdbc-password", entry.getValue());
      }
      GravitinoCatalog catalog = postgresCatalog(properties);
      TrinoException e =
          Assertions.assertThrows(
              TrinoException.class,
              () -> adapter.buildInternalConnectorConfig(catalog, new Credential[0]),
              entry.getKey());
      Assertions.assertTrue(e.getMessage().contains("jdbc-password"), e.getMessage());
      Assertions.assertTrue(e.getMessage().contains("include_credential_secrets"), e.getMessage());
      Assertions.assertFalse(e.getMessage().contains("jdbc-user"), e.getMessage());
      if (entry.getValue() != null && !entry.getValue().isBlank()) {
        Assertions.assertFalse(e.getMessage().contains(entry.getValue()), e.getMessage());
      }
    }

    // The user is checked the same way.
    GravitinoCatalog maskedUser =
        postgresCatalog(
            ImmutableMap.of(
                "jdbc-url", "jdbc:postgresql://localhost:5432/test",
                "jdbc-user", "******",
                "jdbc-password", "******"));
    TrinoException e =
        Assertions.assertThrows(
            TrinoException.class,
            () -> adapter.buildInternalConnectorConfig(maskedUser, new Credential[0]));
    Assertions.assertTrue(e.getMessage().contains("jdbc-user and jdbc-password"), e.getMessage());
  }

  @Test
  public void testVendedCredentialReplacesMaskedProperties() throws Exception {
    GravitinoCatalog catalog =
        postgresCatalog(
            ImmutableMap.of(
                "jdbc-url", "jdbc:postgresql://localhost:5432/test",
                "jdbc-user", "******",
                "jdbc-password", "******"));
    Map<String, String> config =
        new PostgreSQLConnectorAdapter()
            .buildInternalConnectorConfig(
                catalog, new Credential[] {new JdbcCredential("vended", "vended-pw")});
    Assertions.assertEquals("vended", config.get("connection-user"));
    Assertions.assertEquals("vended-pw", config.get("connection-password"));
  }

  private static GravitinoCatalog postgresCatalog(Map<String, String> properties) {
    Catalog mockCatalog =
        TestGravitinoCatalog.mockCatalog(
            "test_catalog", "jdbc-postgresql", "test catalog", Catalog.Type.RELATIONAL, properties);
    return new GravitinoCatalog("test", mockCatalog);
  }
}
