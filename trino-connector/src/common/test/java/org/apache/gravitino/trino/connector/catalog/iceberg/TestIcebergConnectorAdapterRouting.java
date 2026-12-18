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

import com.google.common.collect.ImmutableMap;
import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.trino.connector.GravitinoConfig;
import org.apache.gravitino.trino.connector.metadata.GravitinoCatalog;
import org.junit.jupiter.api.Test;

public class TestIcebergConnectorAdapterRouting {

  private static final String IRC = "http://irc-host:9001/iceberg";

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
  public void testOtherProvidersAreNeverRouted() {
    GravitinoCatalog catalog =
        catalog("jdbc-postgresql", ImmutableMap.of("__gravitino.iceberg.rest-uri", IRC));

    assertFalse(
        IcebergConnectorAdapter.isRoutedThroughIcebergRest(
            catalog, config(ImmutableMap.of("gravitino.iceberg.rest-uri", IRC))));
  }
}
