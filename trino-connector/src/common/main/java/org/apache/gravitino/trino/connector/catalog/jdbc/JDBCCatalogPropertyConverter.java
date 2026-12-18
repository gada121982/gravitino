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

package org.apache.gravitino.trino.connector.catalog.jdbc;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import io.trino.spi.TrinoException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.collections4.bidimap.TreeBidiMap;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.secret.SecretConstants;
import org.apache.gravitino.trino.connector.GravitinoErrorCode;
import org.apache.gravitino.trino.connector.catalog.CatalogPropertyConverter;

/**
 * Property converter for JDBC catalog properties. Handles the conversion of property keys between
 * Trino and Gravitino formats for JDBC catalogs, including connection, authentication, and general
 * configuration properties.
 */
public class JDBCCatalogPropertyConverter extends CatalogPropertyConverter {

  /** Property key for JDBC connection URL. */
  public static final String JDBC_CONNECTION_URL_KEY = "connection-url";

  /** Property key for JDBC connection username. */
  public static final String JDBC_CONNECTION_USER_KEY = "connection-user";

  /** Property key for JDBC connection password. */
  public static final String JDBC_CONNECTION_PASSWORD_KEY = "connection-password";

  /** What the Gravitino server reports in place of a secret property it does not reveal. */
  private static final String MASKED_VALUE = "******";

  private static final TreeBidiMap<String, String> TRINO_KEY_TO_GRAVITINO_KEY =
      new TreeBidiMap<>(
          new ImmutableMap.Builder<String, String>()
              // Key is the Trino property, value is the Gravitino property
              .put(JDBC_CONNECTION_URL_KEY, "jdbc-url")

              // Data source authentication
              .put(JDBC_CONNECTION_USER_KEY, "jdbc-user")
              .put(JDBC_CONNECTION_PASSWORD_KEY, "jdbc-password")
              .build());

  /** Set of required properties for JDBC connection. */
  public static final Set<String> REQUIRED_PROPERTIES =
      Sets.newHashSet(
          JDBC_CONNECTION_URL_KEY, JDBC_CONNECTION_USER_KEY, JDBC_CONNECTION_PASSWORD_KEY);

  @Override
  public TreeBidiMap<String, String> engineToGravitinoMapping() {
    return TRINO_KEY_TO_GRAVITINO_KEY;
  }

  @Override
  public Map<String, String> gravitinoToEngineProperties(Map<String, String> properties) {
    Map<String, String> trinoProperties = super.gravitinoToEngineProperties(properties);
    for (String requiredProperty : REQUIRED_PROPERTIES) {
      if (!trinoProperties.containsKey(requiredProperty)) {
        throw new IllegalArgumentException("Missing required property: " + requiredProperty);
      }
    }

    return trinoProperties;
  }

  /**
   * Injects JDBC user and password from vended credentials into the Gravitino-format properties
   * map. If no {@link JdbcCredential} is present in the array, the map is left unchanged so that
   * existing properties serve as fallback.
   *
   * @param credentials the credentials returned by the server; may be empty
   * @param gravitinoProps the mutable Gravitino-format properties map to update
   */
  public static void applyJdbcCredential(
      Credential[] credentials, Map<String, String> gravitinoProps) {
    for (Credential credential : credentials) {
      if (credential instanceof JdbcCredential) {
        JdbcCredential jdbcCredential = (JdbcCredential) credential;
        gravitinoProps.put(
            TRINO_KEY_TO_GRAVITINO_KEY.get(JDBC_CONNECTION_USER_KEY), jdbcCredential.jdbcUser());
        gravitinoProps.put(
            TRINO_KEY_TO_GRAVITINO_KEY.get(JDBC_CONNECTION_PASSWORD_KEY),
            jdbcCredential.jdbcPassword());
        return;
      }
    }
  }

  /**
   * Fails when the JDBC user or password of a catalog did not resolve: missing, blank, the masked
   * placeholder or a secret URN. The Gravitino server reveals them only to an account that holds
   * both use_secrets and include_credential_secrets on the catalog. A connector built with the
   * placeholder would be cached and fail every sign-in to the database, so the catalog is left
   * unregistered instead and the next catalog load tries again.
   *
   * @param catalogName the catalog the properties belong to, for the error message
   * @param gravitinoProps the Gravitino-format properties, after secrets and credentials are
   *     applied
   * @throws TrinoException if the user or the password did not resolve
   */
  public static void requireResolvedJdbcCredential(
      String catalogName, Map<String, String> gravitinoProps) {
    List<String> unresolved = new ArrayList<>();
    for (String trinoKey : List.of(JDBC_CONNECTION_USER_KEY, JDBC_CONNECTION_PASSWORD_KEY)) {
      String gravitinoKey = TRINO_KEY_TO_GRAVITINO_KEY.get(trinoKey);
      if (!isResolved(gravitinoProps.get(gravitinoKey))) {
        unresolved.add(gravitinoKey);
      }
    }
    if (!unresolved.isEmpty()) {
      // Names the keys only: the values may be secrets.
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_MISSING_REQUIRED_PROPERTY,
          String.format(
              "The %s of catalog %s did not resolve (missing, masked or a secret reference): the"
                  + " connector's Gravitino account needs use_secrets and"
                  + " include_credential_secrets on the catalog",
              String.join(" and ", unresolved), catalogName));
    }
  }

  private static boolean isResolved(String value) {
    return StringUtils.isNotBlank(value)
        && !MASKED_VALUE.equals(value)
        && !value.startsWith(SecretConstants.URN_PREFIX);
  }
}
