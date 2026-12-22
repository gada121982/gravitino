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
package org.apache.gravitino.trino.connector.catalog.iceberg;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.security.ConnectorIdentity;
import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.trino.connector.GravitinoConfig;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorMetadataAdapter;
import org.apache.gravitino.trino.connector.metadata.GravitinoCatalog;
import org.apache.gravitino.trino.connector.security.GravitinoAuthProvider;
import org.junit.jupiter.api.Test;

public class TestIcebergConnectorAdapterRouting {

  private static final String IRC = "http://irc-host:9001/iceberg";

  private static final GravitinoCatalog ROUTED =
      catalog(
          "lakehouse-iceberg",
          ImmutableMap.of("catalog-backend", "jdbc", "__gravitino.iceberg.rest-uri", IRC));

  /** The settings under which both servers are sent the token of the user. */
  private static final Map<String, String> USER_TOKEN_FOR_BOTH =
      ImmutableMap.of(
          "gravitino.iceberg.rest-table-lookup-enabled", "true",
          "gravitino.client.authType", "oauth2",
          "gravitino.client.oauth2.serverUri", "http://idp",
          "gravitino.client.oauth2.path", "oauth2/token",
          "gravitino.client.oauth2.credential", "id:secret",
          "gravitino.client.oauth2.scope", "test",
          "gravitino.client.session.forwardUser", "true");

  private static GravitinoConfig config(Map<String, String> extra) {
    Map<String, String> properties = new HashMap<>();
    properties.put("gravitino.uri", "http://127.0.0.1:8090");
    properties.put("gravitino.metalake", "test");
    properties.putAll(extra);
    return new GravitinoConfig(properties);
  }

  private static GravitinoCatalog catalog(String provider, Map<String, String> properties) {
    return new GravitinoCatalog("test", provider, "c1", properties, 5L);
  }

  @Test
  public void testRoutedWhenAnEndpointIsEmbedded() {
    GravitinoCatalog catalog =
        catalog(
            "lakehouse-iceberg",
            ImmutableMap.of("catalog-backend", "jdbc", "__gravitino.iceberg.rest-uri", IRC));
    GravitinoConfig config = config(ImmutableMap.of());

    assertTrue(IcebergConnectorAdapter.isRoutedThroughIcebergRest(catalog, config));
    assertFalse(new IcebergConnectorAdapter(config).needsCatalogCredentials(catalog));
  }

  @Test
  public void testRoutedWhenTheEndpointIsConfigured() {
    GravitinoCatalog catalog =
        catalog("lakehouse-iceberg", ImmutableMap.of("catalog-backend", "jdbc"));

    assertTrue(
        IcebergConnectorAdapter.isRoutedThroughIcebergRest(
            catalog, config(ImmutableMap.of("gravitino.iceberg.rest-uri", IRC))));
  }

  @Test
  public void testNotRoutedWithoutAnEndpoint() {
    GravitinoCatalog catalog =
        catalog("lakehouse-iceberg", ImmutableMap.of("catalog-backend", "jdbc"));
    GravitinoConfig config = config(ImmutableMap.of());

    assertFalse(IcebergConnectorAdapter.isRoutedThroughIcebergRest(catalog, config));
    assertTrue(new IcebergConnectorAdapter(config).needsCatalogCredentials(catalog));
  }

  @Test
  public void testRestBackendFollowsRouteRestBackend() {
    GravitinoCatalog catalog =
        catalog(
            "lakehouse-iceberg",
            ImmutableMap.of("catalog-backend", "rest", "__gravitino.iceberg.rest-uri", IRC));

    assertFalse(
        IcebergConnectorAdapter.isRoutedThroughIcebergRest(catalog, config(ImmutableMap.of())));
    assertTrue(
        IcebergConnectorAdapter.isRoutedThroughIcebergRest(
            catalog,
            config(ImmutableMap.of("gravitino.iceberg.rest-route-rest-backend", "true"))));
  }

  @Test
  public void testTablesAreLookedUpInternallyOnlyWhenEnabledAndRouted() throws Exception {
    assertTrue(looksUpTablesInternally(ROUTED, USER_TOKEN_FOR_BOTH));
    assertFalse(
        looksUpTablesInternally(
            ROUTED, with(USER_TOKEN_FOR_BOTH, "gravitino.iceberg.rest-table-lookup-enabled", "")));
    assertFalse(
        looksUpTablesInternally(
            catalog(
                "lakehouse-iceberg",
                ImmutableMap.of(
                    "catalog-backend", "rest", "uri", IRC, "__gravitino.iceberg.rest-uri", IRC)),
            USER_TOKEN_FOR_BOTH));
  }

  @Test
  public void testTablesAreLookedUpInternallyOnlyWithTheTokenOfTheUserForBothServers()
      throws Exception {
    // The Gravitino server checks the account of the connector, or a user known by name only
    assertFalse(
        looksUpTablesInternally(
            ROUTED, with(USER_TOKEN_FOR_BOTH, "gravitino.client.session.forwardUser", "false")));
    Map<String, String> simple =
        with(USER_TOKEN_FOR_BOTH, "gravitino.client.authType", "simple");
    assertFalse(looksUpTablesInternally(ROUTED, simple));
    assertFalse(
        looksUpTablesInternally(
            ROUTED,
            with(
                with(simple, "gravitino.iceberg.rest-catalog.security", "OAUTH2"),
                "gravitino.iceberg.rest-catalog.session",
                "USER")));
    // It is sent another credential of the session than the Iceberg REST server
    assertFalse(
        looksUpTablesInternally(
            ROUTED,
            with(USER_TOKEN_FOR_BOTH, GravitinoAuthProvider.USER_TOKEN_CREDENTIAL_KEY, "other")));
    // The Iceberg REST server checks the account of the catalog, or nobody
    assertFalse(
        looksUpTablesInternally(
            ROUTED, with(USER_TOKEN_FOR_BOTH, "gravitino.iceberg.rest-catalog.session", "NONE")));
    assertFalse(
        looksUpTablesInternally(
            ROUTED,
            with(
                with(USER_TOKEN_FOR_BOTH, "gravitino.iceberg.rest-catalog.security", "NONE"),
                "gravitino.iceberg.rest-catalog.session",
                "USER")));
  }

  @Test
  public void testSettingsOfTheCatalogCount() throws Exception {
    assertFalse(
        looksUpTablesInternally(
            catalog(
                "lakehouse-iceberg",
                ImmutableMap.of(
                    "catalog-backend",
                    "jdbc",
                    "__gravitino.iceberg.rest-uri",
                    IRC,
                    "trino.bypass.iceberg.rest-catalog.session",
                    "NONE")),
            USER_TOKEN_FOR_BOTH));
  }

  @Test
  public void testTablesAreNotLookedUpInternallyInASessionWithoutAToken() throws Exception {
    CatalogConnectorMetadataAdapter adapter = metadataAdapter(ROUTED, USER_TOKEN_FOR_BOTH);
    assertFalse(adapter.looksUpTablesInternally(session(ImmutableMap.of())));
    assertFalse(adapter.looksUpTablesInternally(session(ImmutableMap.of("token", ""))));
    assertTrue(adapter.looksUpTablesInternally(session(ImmutableMap.of("token", "t"))));
  }

  private static Map<String, String> with(Map<String, String> config, String key, String value) {
    Map<String, String> changed = new HashMap<>(config);
    changed.remove(key);
    if (!value.isEmpty()) {
      changed.put(key, value);
    }
    return changed;
  }

  private static boolean looksUpTablesInternally(
      GravitinoCatalog catalog, Map<String, String> extra) throws Exception {
    return metadataAdapter(catalog, extra)
        .looksUpTablesInternally(session(ImmutableMap.of("token", "t")));
  }

  /** The metadata adapter for the configuration the internal connector really gets. */
  private static CatalogConnectorMetadataAdapter metadataAdapter(
      GravitinoCatalog catalog, Map<String, String> extra) throws Exception {
    IcebergConnectorAdapter adapter = new IcebergConnectorAdapter(config(extra));
    return adapter.getMetadataAdapter(
        catalog, adapter.buildInternalConnectorConfig(catalog, new Credential[0]));
  }

  private static ConnectorSession session(Map<String, String> extraCredentials) {
    ConnectorSession session = mock(ConnectorSession.class);
    when(session.getIdentity())
        .thenReturn(
            ConnectorIdentity.forUser("user").withExtraCredentials(extraCredentials).build());
    return session;
  }

  @Test
  public void testOtherProvidersAreNeverRouted() {
    GravitinoCatalog catalog =
        catalog("jdbc-postgresql", ImmutableMap.of("__gravitino.iceberg.rest-uri", IRC));

    assertFalse(
        IcebergConnectorAdapter.isRoutedThroughIcebergRest(
            catalog, config(ImmutableMap.of("gravitino.iceberg.rest-uri", IRC))));
  }
}
