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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.ws.rs.core.HttpHeaders;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.credential.CredentialPrivilege;
import org.apache.gravitino.iceberg.common.IcebergConfig;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.Endpoint;
import org.apache.iceberg.rest.ErrorHandlers;
import org.apache.iceberg.rest.HTTPClient;
import org.apache.iceberg.rest.ParserContext;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.ResourcePaths;
import org.apache.iceberg.rest.auth.AuthManager;
import org.apache.iceberg.rest.auth.AuthManagers;
import org.apache.iceberg.rest.auth.AuthSession;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.PlanTableScanRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.RemoteSignRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.PlanTableScanResponse;
import org.apache.iceberg.rest.responses.RemoteSignResponse;
import org.apache.iceberg.types.TypeUtil;

/**
 * A {@link CatalogWrapperForREST} for a federated Iceberg REST catalog (the underlying catalog is a
 * {@link RESTCatalog}).
 *
 * <p>Federation-specific behavior is expressed through polymorphic overrides instead of {@code
 * instanceof RESTCatalog} checks scattered across the base class. Table load, create and register
 * use authenticated REST calls so {@code X-Iceberg-Access-Delegation} can be forwarded when the
 * client requested credential vending. Update still uses the Iceberg Catalog API.
 *
 * <p>When the client requests {@code remote-signing}, the response carries this server's signer
 * configuration, and {@link #remoteSign} proxies each signing request to the signer endpoint the
 * remote catalog advertises (for example Lakekeeper's per-table signer route).
 *
 * <p>By default the wrapper passes through the storage credentials the remote catalog vends and
 * never injects Gravitino-generated credentials. With {@code
 * rest-backend-storage-credential-source=local}, it never asks the remote catalog for credentials
 * and instead issues them through this catalog's own credential providers, scoped to the table
 * location and to the caller's privilege, exactly as for a local catalog.
 *
 * <p>Portions of the table update handling are derived from Apache Iceberg's {@code
 * org.apache.iceberg.rest.CatalogHandlers}:
 * https://github.com/apache/iceberg/blob/2abac79fcae94b5ad039bd09f7235be191b0761e/core/src/main/java/org/apache/iceberg/rest/CatalogHandlers.java
 */
public class FederatedCatalogWrapper extends CatalogWrapperForREST {

  private static final String FORMAT_VERSION = "format-version";
  private static final Schema EMPTY_SCHEMA = new Schema();
  private static final String X_ICEBERG_ACCESS_DELEGATION = "X-Iceberg-Access-Delegation";
  private static final String VENDED_CREDENTIALS = "vended-credentials";
  private static final String REMOTE_SIGNING = "remote-signing";
  // Asks for a table without credentials. A catalog that vends credentials unasked, as Lakekeeper
  // does for S3, answers "not modified" only then: otherwise the client might need new ones.
  private static final String CLIENT_MANAGED = "client-managed";
  // Client config key carrying the upstream catalog's advertised remote-sign endpoint.
  private static final String S3_SIGNER_ENDPOINT = "s3.signer.endpoint";
  // Reserved REST catalog property naming the path segment the remote catalog is addressed under
  // (Lakekeeper puts the warehouse id here). ResourcePaths keeps its own copy private.
  private static final String REST_PREFIX_PROPERTY = "prefix";

  /**
   * Config keys carrying the remote catalog's own remote-signing setup: where to sign and whether
   * to sign. They address the remote catalog (Lakekeeper advertises its base URI, which may be an
   * in-cluster address clients cannot resolve), and signing must not bypass this server anyway.
   * They are dropped from every remote table response; {@link #withRemoteSigning} adds this
   * server's signer config back when the client asks for remote signing. Both the S3-namespaced
   * keys (Iceberg 1.10 and older clients) and the generic ones (Iceberg 1.11+) are listed.
   */
  private static final Set<String> REMOTE_SIGNER_CONFIG_KEYS =
      ImmutableSet.of(
          "s3.remote-signing-enabled",
          "s3.signer",
          "s3.signer.uri",
          "s3.signer.endpoint",
          "signer.uri",
          "signer.endpoint");

  /**
   * Config key prefixes that carry storage credentials. With Gravitino credential vending, keys
   * with these prefixes are dropped from remote responses so remote credentials never reach
   * clients.
   */
  private static final List<String> REMOTE_CREDENTIAL_KEY_PREFIXES =
      ImmutableList.of(
          "s3.access-key-id",
          "s3.secret-access-key",
          "s3.session-token",
          "s3.remote-signing-enabled",
          "gcs.oauth2.",
          "adls.sas-token",
          "client.access-key-id",
          "client.access-key-secret",
          "client.security-token",
          "client.refresh-credentials-",
          "s3.refresh-credentials-",
          "s3.sse.key",
          "adls.token",
          "adls.auth.shared-key.",
          "gcs.client-lib-token",
          "gcs.encryption-key",
          "gcs.decryption-key",
          "token",
          "urn:ietf:params:oauth:token-type:");

  /** Upper bound on the columns kept in {@link #loadedVersions}: about 30 MB for a catalog. */
  private static final long MAX_LOADED_VERSION_COLUMNS = 50_000L;

  /** How long the version of a table that nobody loads is kept. */
  private static final Duration LOADED_VERSION_IDLE_TIME = Duration.ofHours(1);

  /**
   * The version of each table that this server loaded last, with the ETag the remote catalog gave
   * it. An entry says nothing about the table as it is now, nor about who may see it: {@link
   * #unchangedVersion} uses it only when the remote catalog confirms it for the request at hand.
   */
  private final Cache<TableIdentifier, LoadedVersion> loadedVersions =
      Caffeine.newBuilder()
          .maximumWeight(MAX_LOADED_VERSION_COLUMNS)
          .weigher((TableIdentifier identifier, LoadedVersion loaded) -> loaded.columnCount())
          .expireAfterAccess(LOADED_VERSION_IDLE_TIME)
          .build();

  /**
   * Caches whether the remote catalog advertises the scan-plan endpoint. Only successful lookups
   * are cached, so a failure to reach the remote can be retried. Races just repeat an idempotent
   * lookup.
   */
  private volatile Boolean remoteSupportsScanPlan;

  // Caches the upstream (remote catalog) signer endpoint per table. The endpoint embeds stable
  // identifiers (e.g. Lakekeeper's warehouse-id + table-uuid), so it is resolved once per table
  // and reused for every subsequent sign, avoiding an extra loadTable round-trip per S3 request.
  private final Map<TableIdentifier, String> signerPathCache = new ConcurrentHashMap<>();

  /** Whether storage credentials come from this catalog's providers rather than the remote. */
  private final boolean vendCredentialsLocally;

  /**
   * Creates a federated wrapper.
   *
   * @param catalogName the catalog name.
   * @param config the Iceberg catalog configuration (backend {@code rest}).
   */
  public FederatedCatalogWrapper(String catalogName, IcebergConfig config) {
    super(catalogName, config);
    // A service account's credentials reflect what the service account may do, not the caller,
    // so a catalog connected as a service account never passes the remote's credentials through.
    this.vendCredentialsLocally =
        IcebergConstants.REST_BACKEND_STORAGE_CREDENTIAL_SOURCE_LOCAL.equals(
                config.get(IcebergConfig.REST_BACKEND_STORAGE_CREDENTIAL_SOURCE))
            || config.isRestBackendServiceAccount();
  }

  /**
   * Requires local authorization when the remote catalog is accessed as a service account.
   *
   * @param serverContext the REST server context
   */
  @Override
  public void validateServerContext(IcebergRESTServerContext serverContext) {
    if (getIcebergConfig().isRestBackendServiceAccount()
        && !serverContext.isAuthorizationEnabled()) {
      throw new IllegalArgumentException(
          String.format(
              "Catalog %s connects to its remote catalog as a service account (%s=%s), which"
                  + " requires authorization to be enabled",
              catalogCredentialManager.catalogName(),
              IcebergConstants.REST_BACKEND_AUTH_TYPE,
              IcebergConstants.REST_BACKEND_AUTH_TYPE_SERVICE_ACCOUNT));
    }
  }

  /**
   * Reports whether the remote catalog receives the calling user's access token.
   *
   * @return {@code true} for a user-token connection, or {@code false} for a service account
   */
  @Override
  public boolean forwardsUserToken() {
    return !getIcebergConfig().isRestBackendServiceAccount();
  }

  /**
   * Keeps cleanup of the remote catalog's files on the remote server.
   *
   * @return {@code false}, since this server must forward purge requests to the remote catalog
   */
  @Override
  public boolean supportsAsyncPurge() {
    return false;
  }

  /**
   * Forwards a purge to the remote catalog, which owns deletion of the table's files.
   *
   * @param tableIdentifier the table to purge
   */
  @Override
  public void purgeTable(TableIdentifier tableIdentifier) {
    invalidateTableMetadata(tableIdentifier);
    CatalogHandlers.purgeTable(getCatalog(), tableIdentifier);
  }

  /**
   * Creates a table on the remote REST catalog.
   *
   * <p>Always uses a dedicated REST POST, including staged create, rather than Iceberg's Catalog
   * API. When credential vending is requested the {@code X-Iceberg-Access-Delegation:
   * vended-credentials} header is forwarded so the remote catalog returns {@code
   * storage-credentials} inline. Upstream credential refresh endpoints are rewritten to this IRC
   * catalog.
   *
   * @param namespace the namespace that will own the table.
   * @param request the create-table request.
   * @param accessDelegation the access delegation the client requested.
   * @return the create response, including rewritten remote credentials or this server's signer
   *     configuration when requested.
   */
  @Override
  public LoadTableResponse createTable(
      Namespace namespace, CreateTableRequest request, IcebergAccessDelegation accessDelegation) {
    request.validate();
    validateCreateRequest(request);
    TableIdentifier identifier = TableIdentifier.of(namespace, request.name());
    boolean requestCredential = accessDelegation.requestVendedCredentials();
    LoadTableResponse response;
    if (!vendCredentialsLocally) {
      response = createTableViaREST(namespace, request, requestCredential);
    } else {
      // The creator owns the new table, so it receives write credentials, as for a local catalog.
      response =
          withLocalCredentials(
              identifier,
              createTableViaREST(namespace, request, false),
              requestCredential,
              CredentialPrivilege.WRITE);
    }
    return withRemoteSigning(identifier, response, accessDelegation);
  }

  /**
   * Loads a table from the remote REST catalog.
   *
   * <p>Always uses a dedicated REST GET rather than Iceberg's {@link RESTCatalog#loadTable}, which
   * cannot send {@code X-Iceberg-Access-Delegation}. When credential vending is requested the
   * header is forwarded so the remote catalog returns {@code storage-credentials} inline. Upstream
   * credential refresh endpoints are rewritten to this IRC catalog. With Gravitino credential
   * vending, the remote is not asked for credentials and this catalog's providers issue them for
   * the caller's {@code privilege}; otherwise the remote catalog decides what to vend.
   *
   * @param identifier the table identifier.
   * @param accessDelegation the access delegation the client requested.
   * @param privilege the caller's privilege, used only with Gravitino credential vending.
   * @return the load-table response, including rewritten remote credentials or this server's signer
   *     configuration when requested.
   */
  @Override
  public LoadTableResponse loadTable(
      TableIdentifier identifier,
      IcebergAccessDelegation accessDelegation,
      CredentialPrivilege privilege) {
    boolean requestCredential = accessDelegation.requestVendedCredentials();
    LoadTableResponse response =
        vendCredentialsLocally
            ? withLocalCredentials(
                identifier, loadTableViaREST(identifier, false), requestCredential, privilege)
            : loadTableViaREST(identifier, requestCredential);
    return withRemoteSigning(identifier, response, accessDelegation);
  }

  /**
   * Asks the remote catalog whether a table still is in the version that this server loaded last.
   *
   * <p>The remote catalog receives the same request as for a complete load, with the caller's
   * identity, so it checks the caller's permission and the existence of the table as always. It
   * then compares versions instead of sending the metadata. Any other answer, a failure included,
   * leaves the decision to a complete load.
   *
   * @param identifier the table identifier
   * @return the version loaded last if it is the current one, or empty if only a complete load can
   *     tell the current version
   */
  @Override
  public Optional<TableVersion> unchangedVersion(TableIdentifier identifier) {
    LoadedVersion loaded = loadedVersions.getIfPresent(identifier);
    if (loaded == null) {
      return Optional.empty();
    }
    Map<String, String> requestHeaders =
        ImmutableMap.of(
            HttpHeaders.IF_NONE_MATCH, loaded.etag, X_ICEBERG_ACCESS_DELEGATION, CLIENT_MANAGED);
    Map<String, String> responseHeaders = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
    LoadTableResponse changed;
    try {
      changed =
          getRESTLoadTable(
              (RESTCatalog) getCatalog(), identifier, requestHeaders, responseHeaders::putAll);
    } catch (RuntimeException e) {
      LOG.debug("Cannot tell whether table {} has changed, loading it", identifier, e);
      return Optional.empty();
    }
    // The client returns null for every answer without content, so the ETag has to confirm it.
    return changed == null && loaded.etag.equals(responseHeaders.get(HttpHeaders.ETAG))
        ? Optional.of(loaded.version)
        : Optional.empty();
  }

  /**
   * Registers a table on the remote REST catalog.
   *
   * <p>Always uses a dedicated REST POST rather than Iceberg's Catalog API. When credential vending
   * is requested the {@code X-Iceberg-Access-Delegation: vended-credentials} header is forwarded so
   * the remote catalog returns {@code storage-credentials} inline. Upstream credential refresh
   * endpoints are rewritten to this IRC catalog.
   *
   * @param namespace the namespace that will own the table.
   * @param request the register-table request.
   * @param accessDelegation the access delegation the client requested.
   * @return the register response, including rewritten remote credentials or this server's signer
   *     configuration when requested.
   */
  @Override
  public LoadTableResponse registerTable(
      Namespace namespace, RegisterTableRequest request, IcebergAccessDelegation accessDelegation) {
    TableIdentifier identifier = TableIdentifier.of(namespace, request.name());
    boolean requestCredential = accessDelegation.requestVendedCredentials();
    LoadTableResponse response;
    if (!vendCredentialsLocally) {
      response = registerTableViaREST(namespace, request, requestCredential);
    } else {
      // The registering user owns the table, so it receives write credentials, as for a local
      // catalog.
      response =
          withLocalCredentials(
              identifier,
              registerTableViaREST(namespace, request, false),
              requestCredential,
              CredentialPrivilege.WRITE);
    }
    return withRemoteSigning(identifier, response, accessDelegation);
  }

  @Override
  public RemoteSignResponse remoteSign(
      TableIdentifier tableIdentifier, RemoteSignRequest request, CredentialPrivilege privilege) {
    RESTCatalog restCatalog = (RESTCatalog) getCatalog();
    Map<String, String> properties = Maps.newHashMap(restCatalog.properties());
    // The remote catalog may advertise a non-spec signer endpoint (e.g. Lakekeeper uses
    // v1/signer/{warehouse-id}/tabular-id/{table-uuid}/v1/aws/s3/sign). Proxy to the advertised
    // path rather than the Iceberg-spec .../sign path, which the remote catalog may not serve.
    String signPath = resolveUpstreamSignPath(restCatalog, tableIdentifier, properties);
    return callRemoteCatalog(
        restCatalog,
        String.format("remote signing for table: %s", tableIdentifier),
        client ->
            client.post(
                signPath,
                request,
                RemoteSignResponse.class,
                Collections.emptyMap(),
                ErrorHandlers.tableErrorHandler()));
  }

  /**
   * Resolves the sign path to proxy to on the remote REST catalog. Prefers the endpoint the remote
   * catalog advertises via {@code s3.signer.endpoint} (cached per table); falls back to the
   * Iceberg-spec {@code .../sign} path for spec-compliant remote catalogs that do not advertise a
   * custom endpoint.
   */
  private String resolveUpstreamSignPath(
      RESTCatalog restCatalog, TableIdentifier tableIdentifier, Map<String, String> properties) {
    String cached = signerPathCache.get(tableIdentifier);
    if (cached != null) {
      return cached;
    }

    String advertised;
    try {
      advertised = fetchUpstreamSignerEndpoint(restCatalog, tableIdentifier, properties);
    } catch (NoSuchTableException e) {
      // A staged create (CTAS) registers the table upstream but leaves it uncommitted, and a
      // remote catalog may refuse to load it while still being able to sign for it — Lakekeeper
      // returns 404 for loadTable on a staged table, yet its signer resolves staged tables. Fall
      // back to the prefix-scoped signer route, which identifies the table by the request location
      // instead of by name. Deliberately not cached: once the create commits, the table-specific
      // endpoint advertised by the remote catalog is the stricter choice.
      String prefixScopedPath = prefixScopedSignPath(properties);
      if (prefixScopedPath == null) {
        throw e;
      }
      LOG.debug(
          "Remote catalog cannot load table {} (likely a staged create); signing via the "
              + "prefix-scoped route {}",
          tableIdentifier,
          prefixScopedPath);
      return prefixScopedPath;
    }

    String resolved =
        advertised != null
            ? advertised
            : ResourcePaths.forCatalogProperties(properties).remoteSign(tableIdentifier);
    signerPathCache.put(tableIdentifier, resolved);
    return resolved;
  }

  /**
   * Builds the prefix-scoped S3 signer route, which signs by request location rather than by table
   * identity and therefore also serves tables that are not committed yet. Returns {@code null} when
   * the remote catalog does not use a prefix, in which case no such route exists.
   */
  @Nullable
  @VisibleForTesting
  static String prefixScopedSignPath(Map<String, String> properties) {
    String prefix = properties.get(REST_PREFIX_PROPERTY);
    if (StringUtils.isBlank(prefix)) {
      return null;
    }
    return String.format("v1/%s/v1/aws/s3/sign", RESTUtil.encodeString(prefix));
  }

  /**
   * Fetches the remote catalog's advertised {@code s3.signer.endpoint} for a table by loading it
   * with remote-signing access delegation. Returns {@code null} when the remote catalog does not
   * advertise a custom signer endpoint.
   */
  private static String fetchUpstreamSignerEndpoint(
      RESTCatalog restCatalog, TableIdentifier identifier, Map<String, String> properties) {
    String tablePath = ResourcePaths.forCatalogProperties(properties).table(identifier);
    LoadTableResponse response =
        callRemoteCatalog(
            restCatalog,
            String.format("resolving signer endpoint: %s", identifier),
            client ->
                client.get(
                    tablePath,
                    LoadTableResponse.class,
                    ImmutableMap.of(X_ICEBERG_ACCESS_DELEGATION, REMOTE_SIGNING),
                    ErrorHandlers.tableErrorHandler()));
    return response.config() == null ? null : response.config().get(S3_SIGNER_ENDPOINT);
  }

  @Override
  public LoadTableResponse updateTable(
      TableIdentifier tableIdentifier, UpdateTableRequest updateTableRequest) {
    return tableUpdateInternal(tableIdentifier, updateTableRequest);
  }

  @Override
  Map<String, String> buildCatalogConfigToClients() {
    Map<String, String> merged = ((RESTCatalog) getCatalog()).properties();
    return filterCatalogConfigForClients(merged != null ? merged : Collections.emptyMap());
  }

  /**
   * Fetches table credentials from the remote REST catalog, or, with Gravitino credential vending,
   * issues them through this catalog's credential providers for the caller's {@code privilege}.
   *
   * <p>The upstream credentials are rewritten via {@link IcebergRESTUtils#rewriteTableCredentials}
   * so their {@code refresh-credentials-endpoint} points at this IRC catalog rather than the remote
   * catalog, consistent with the {@link #loadTable}/{@code createTable} federation paths.
   *
   * @param identifier the table identifier.
   * @param privilege the caller's privilege, used only with Gravitino credential vending.
   * @return the remote credentials with IRC-local refresh endpoints.
   */
  @Override
  public LoadCredentialsResponse getTableCredentials(
      TableIdentifier identifier, CredentialPrivilege privilege) {
    if (vendCredentialsLocally) {
      return super.getTableCredentials(identifier, privilege);
    }
    LoadCredentialsResponse upstream =
        getRESTTableCredentials((RESTCatalog) getCatalog(), identifier);
    return IcebergRESTUtils.rewriteTableCredentials(
        catalogCredentialManager.catalogName(), identifier, upstream);
  }

  /**
   * Delegates scan planning to the remote REST catalog instead of executing it locally.
   *
   * <p>When credential vending is requested, the {@code X-Iceberg-Access-Delegation:
   * vended-credentials} header is forwarded so the remote catalog returns credentials inline. Any
   * upstream credential refresh endpoints are rewritten to point at this IRC instance.
   *
   * @param tableIdentifier the table to scan.
   * @param scanRequest the scan request parameters.
   * @param requestCredentialVending whether the client requested vended credentials.
   * @param privilege the caller's privilege, used only with Gravitino credential vending.
   * @return the scan response from the remote catalog, with rewritten credential refresh endpoints.
   */
  @Override
  public PlanTableScanResponse planTableScan(
      TableIdentifier tableIdentifier,
      PlanTableScanRequest scanRequest,
      boolean requestCredentialVending,
      CredentialPrivilege privilege) {
    Table table = getCatalog().loadTable(tableIdentifier);
    if (vendCredentialsLocally) {
      // Drop anything the remote returned unasked, so its credentials never reach the client.
      PlanTableScanResponse response =
          IcebergRESTUtils.copyWithCredentials(
              getRESTTablePlanScan(
                  (RESTCatalog) getCatalog(), tableIdentifier, scanRequest, false, table.specs()),
              Collections.emptyList());
      return requestCredentialVending && !isLocalOrHdfsLocation(table.location())
          ? injectScanCredentials(tableIdentifier, table, response, privilege)
          : response;
    }
    PlanTableScanResponse response =
        getRESTTablePlanScan(
            (RESTCatalog) getCatalog(),
            tableIdentifier,
            scanRequest,
            requestCredentialVending,
            table.specs());
    return IcebergRESTUtils.rewriteScanPlanCredentials(
        catalogCredentialManager.catalogName(), tableIdentifier, response);
  }

  /**
   * Reports whether the remote catalog advertises the scan-plan endpoint, since {@link
   * #planTableScan} delegates planning to it rather than planning locally.
   *
   * <p>The answer comes from the remote catalog's own {@code /v1/config} response and is cached for
   * the lifetime of this wrapper, so the remote is queried at most once rather than on every local
   * {@code /v1/config} call.
   *
   * <p>A remote that omits {@code endpoints} is treated as not supporting scan planning. That
   * matches the Iceberg client, which falls back to a default endpoint set that predates scan
   * planning when the field is absent.
   *
   * <p>If the remote cannot be reached the result is not cached and the endpoint is not advertised,
   * so a later call can still resolve it once the remote recovers. Not advertising is the safe
   * direction here: the endpoint would fail anyway while the remote is unreachable.
   *
   * @return {@code true} if the remote catalog advertises {@code V1_SUBMIT_TABLE_SCAN_PLAN}.
   */
  @Override
  public boolean supportsScanPlanOperations() {
    Boolean cached = remoteSupportsScanPlan;
    if (cached != null) {
      return cached;
    }

    try {
      boolean supported =
          fetchRemoteConfig().endpoints().contains(Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN);
      remoteSupportsScanPlan = supported;
      return supported;
    } catch (Exception e) {
      LOG.warn(
          "Failed to read the endpoints advertised by the remote catalog of {}; not advertising the"
              + " scan plan endpoint",
          catalogCredentialManager.catalogName(),
          e);
      return false;
    }
  }

  /**
   * Fetches the remote catalog's {@code /v1/config} response.
   *
   * <p>The {@code warehouse} query parameter is forwarded when configured, so a remote serving
   * several warehouses returns the endpoint set for the one this catalog federates.
   *
   * <p>{@code RESTCatalog} already fetched this at init but keeps the endpoint set private, so it
   * has to be re-fetched here.
   *
   * @return the remote catalog's config response.
   */
  private ConfigResponse fetchRemoteConfig() {
    RESTCatalog restCatalog = (RESTCatalog) getCatalog();
    String warehouse = restCatalog.properties().get(CatalogProperties.WAREHOUSE_LOCATION);
    Map<String, String> queryParams =
        warehouse == null || warehouse.isEmpty()
            ? Collections.emptyMap()
            : ImmutableMap.of(CatalogProperties.WAREHOUSE_LOCATION, warehouse);

    return callRemoteCatalog(
        restCatalog,
        "reading the remote catalog config",
        client ->
            client.get(
                ResourcePaths.config(),
                queryParams,
                ConfigResponse.class,
                Collections.emptyMap(),
                ErrorHandlers.configErrorHandler()));
  }

  private static LoadCredentialsResponse getRESTTableCredentials(
      RESTCatalog restCatalog, TableIdentifier identifier) {
    Map<String, String> properties = Maps.newHashMap(restCatalog.properties());
    String credentialsPath =
        ResourcePaths.forCatalogProperties(properties).table(identifier) + "/credentials";

    return callRemoteCatalog(
        restCatalog,
        String.format("loading credentials for table: %s", identifier),
        client ->
            client.get(
                credentialsPath,
                LoadCredentialsResponse.class,
                Collections.emptyMap(),
                ErrorHandlers.tableErrorHandler()));
  }

  /**
   * Runs an action against the remote REST catalog through a short-lived authenticated client.
   *
   * <p>Centralizes the auth manager, HTTP client and auth session lifecycle shared by the federated
   * credential, scan-plan and config requests. Resources are closed in reverse order of creation,
   * and a close failure on one does not prevent the others from being closed.
   *
   * @param restCatalog the underlying REST catalog whose properties supply the URI and auth config.
   * @param description what the action is doing, used in close-failure log messages.
   * @param action invoked with a client bound to an authenticated session.
   * @param <T> the action's result type.
   * @return the action's result.
   */
  private static <T> T callRemoteCatalog(
      RESTCatalog restCatalog, String description, Function<RESTClient, T> action) {
    Map<String, String> properties = Maps.newHashMap(restCatalog.properties());

    AuthManager authManager = null;
    RESTClient client = null;
    AuthSession authSession = null;
    try {
      authManager = AuthManagers.loadAuthManager(restCatalog.name(), properties);
      client =
          HTTPClient.builder(properties)
              .uri(properties.get(CatalogProperties.URI))
              .withHeaders(RESTUtil.configHeaders(properties))
              .build();
      authSession = authManager.catalogSession(client, properties);
      return action.apply(client.withAuthSession(authSession));
    } finally {
      closeQuietly(authSession, "auth session", description);
      closeQuietly(client, "REST client", description);
      closeQuietly(authManager, "auth manager", description);
    }
  }

  private static void closeQuietly(
      AutoCloseable closeable, String resourceName, String description) {
    if (closeable == null) {
      return;
    }

    try {
      closeable.close();
    } catch (Exception e) {
      LOG.warn("Failed to close {} when {}", resourceName, description, e);
    }
  }

  /**
   * Sends a {@code POST {table}/plan} request to the remote REST catalog.
   *
   * <p>Follows the same HTTP client lifecycle as {@link #getRESTTableCredentials}. When credential
   * vending is requested, the {@code X-Iceberg-Access-Delegation: vended-credentials} header is
   * included so the remote catalog returns credentials inline in the plan response.
   *
   * <p>The Iceberg response deserializer requires pre-loaded partition specs to parse {@code
   * file-scan-tasks}. These are supplied via a {@link ParserContext} built from the caller-provided
   * {@code specsById} map (typically obtained from a prior {@code loadTable} call).
   *
   * @param restCatalog the underlying REST catalog whose properties supply the URI and auth config.
   * @param identifier the table to plan.
   * @param scanRequest the scan request parameters.
   * @param requestCredentialVending whether to include the access-delegation header.
   * @param specsById partition specs for the table, needed for response deserialization.
   * @return the plan response from the remote catalog.
   */
  private static PlanTableScanResponse getRESTTablePlanScan(
      RESTCatalog restCatalog,
      TableIdentifier identifier,
      PlanTableScanRequest scanRequest,
      boolean requestCredentialVending,
      Map<Integer, PartitionSpec> specsById) {
    Map<String, String> properties = Maps.newHashMap(restCatalog.properties());
    String planPath = ResourcePaths.forCatalogProperties(properties).planTableScan(identifier);

    Map<String, String> headers = accessDelegationHeaders(requestCredentialVending);

    ParserContext parserContext =
        ParserContext.builder()
            .add("specsById", specsById)
            .add("caseSensitive", scanRequest.caseSensitive())
            .build();

    return callRemoteCatalog(
        restCatalog,
        String.format("planning table scan for table: %s", identifier),
        client ->
            client.post(
                planPath,
                scanRequest,
                PlanTableScanResponse.class,
                headers,
                ErrorHandlers.planErrorHandler(),
                ignored -> {},
                parserContext));
  }

  /**
   * Sends a {@code GET {table}} request to the remote REST catalog.
   *
   * <p>Follows the same HTTP client lifecycle as {@link #getRESTTableCredentials}.
   *
   * @param restCatalog the underlying REST catalog whose properties supply the URI and auth config.
   * @param identifier the table to load.
   * @param requestHeaders headers to add to the request.
   * @param responseHeaders receives the headers of the response.
   * @return the load-table response from the remote catalog, or null if it has no content, which
   *     only an {@code If-None-Match} request header permits.
   */
  @Nullable
  private static LoadTableResponse getRESTLoadTable(
      RESTCatalog restCatalog,
      TableIdentifier identifier,
      Map<String, String> requestHeaders,
      Consumer<Map<String, String>> responseHeaders) {
    Map<String, String> properties = Maps.newHashMap(restCatalog.properties());
    String tablePath = ResourcePaths.forCatalogProperties(properties).table(identifier);
    Map<String, String> queryParams = ImmutableMap.of("snapshots", IcebergRESTUtils.SNAPSHOT_ALL);

    return callRemoteCatalog(
        restCatalog,
        String.format("loading table: %s", identifier),
        client ->
            client.get(
                tablePath,
                queryParams,
                LoadTableResponse.class,
                requestHeaders,
                ErrorHandlers.tableErrorHandler(),
                responseHeaders));
  }

  /**
   * Sends a {@code POST {namespace}/tables} request to the remote REST catalog.
   *
   * @param restCatalog the underlying REST catalog whose properties supply the URI and auth config.
   * @param namespace the namespace that will own the table.
   * @param request the create-table request (including staged create).
   * @param requestCredentialVending whether to include the access-delegation header.
   * @return the create response from the remote catalog.
   */
  private static LoadTableResponse getRESTCreateTable(
      RESTCatalog restCatalog,
      Namespace namespace,
      CreateTableRequest request,
      boolean requestCredentialVending) {
    Map<String, String> properties = Maps.newHashMap(restCatalog.properties());
    String tablesPath = ResourcePaths.forCatalogProperties(properties).tables(namespace);

    return callRemoteCatalog(
        restCatalog,
        String.format("creating table: %s.%s", namespace, request.name()),
        client ->
            client.post(
                tablesPath,
                request,
                LoadTableResponse.class,
                accessDelegationHeaders(requestCredentialVending),
                ErrorHandlers.createTableErrorHandler()));
  }

  /**
   * Sends a {@code POST {namespace}/register} request to the remote REST catalog.
   *
   * @param restCatalog the underlying REST catalog whose properties supply the URI and auth config.
   * @param namespace the namespace that will own the table.
   * @param request the register-table request.
   * @param requestCredentialVending whether to include the access-delegation header.
   * @return the register response from the remote catalog.
   */
  private static LoadTableResponse getRESTRegisterTable(
      RESTCatalog restCatalog,
      Namespace namespace,
      RegisterTableRequest request,
      boolean requestCredentialVending) {
    Map<String, String> properties = Maps.newHashMap(restCatalog.properties());
    String registerPath = ResourcePaths.forCatalogProperties(properties).register(namespace);

    return callRemoteCatalog(
        restCatalog,
        String.format("registering table: %s.%s", namespace, request.name()),
        client ->
            client.post(
                registerPath,
                request,
                LoadTableResponse.class,
                accessDelegationHeaders(requestCredentialVending),
                ErrorHandlers.tableErrorHandler()));
  }

  private static Map<String, String> accessDelegationHeaders(boolean requestCredentialVending) {
    return requestCredentialVending
        ? ImmutableMap.of(X_ICEBERG_ACCESS_DELEGATION, VENDED_CREDENTIALS)
        : Collections.emptyMap();
  }

  private LoadTableResponse createTableViaREST(
      Namespace namespace, CreateTableRequest request, boolean requestCredential) {
    LoadTableResponse upstream =
        getRESTCreateTable((RESTCatalog) getCatalog(), namespace, request, requestCredential);
    return rewriteRemoteLoadTable(TableIdentifier.of(namespace, request.name()), upstream);
  }

  private LoadTableResponse loadTableViaREST(
      TableIdentifier identifier, boolean requestCredential) {
    // When credential vending is requested, the remote catalog returns credentials inline.
    Map<String, String> responseHeaders = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
    LoadTableResponse upstream =
        getRESTLoadTable(
            (RESTCatalog) getCatalog(),
            identifier,
            accessDelegationHeaders(requestCredential),
            responseHeaders::putAll);
    TableMetadata metadata = upstream.tableMetadata();
    String etag = responseHeaders.get(HttpHeaders.ETAG);
    if (StringUtils.isNotBlank(etag) && StringUtils.isNotBlank(metadata.metadataFileLocation())) {
      loadedVersions.put(
          identifier,
          new LoadedVersion(
              etag, new TableVersion(metadata.metadataFileLocation(), metadata.schema())));
    }
    return rewriteRemoteLoadTable(identifier, upstream);
  }

  private LoadTableResponse registerTableViaREST(
      Namespace namespace, RegisterTableRequest request, boolean requestCredential) {
    LoadTableResponse upstream =
        getRESTRegisterTable((RESTCatalog) getCatalog(), namespace, request, requestCredential);
    return rewriteRemoteLoadTable(TableIdentifier.of(namespace, request.name()), upstream);
  }

  /**
   * Adds credentials issued by this catalog's credential providers to a response fetched from the
   * remote catalog without vended credentials.
   *
   * @param identifier the table identifier
   * @param remote the remote response
   * @param requestCredential whether the client requested vended credentials
   * @param privilege the caller's privilege on the table
   * @return the response, with Gravitino-issued credentials when they were requested and never with
   *     credentials from the remote catalog
   */
  private LoadTableResponse withLocalCredentials(
      TableIdentifier identifier,
      LoadTableResponse remote,
      boolean requestCredential,
      CredentialPrivilege privilege) {
    // Drop anything the remote returned unasked, so its credentials never reach the client.
    Map<String, String> config =
        Maps.filterKeys(
            remote.config(),
            key -> REMOTE_CREDENTIAL_KEY_PREFIXES.stream().noneMatch(key::startsWith));
    LoadTableResponse withoutRemoteCredentials =
        LoadTableResponse.builder()
            .withTableMetadata(remote.tableMetadata())
            .addAllConfig(config)
            .build();
    return shouldGenerateCredential(
            withoutRemoteCredentials, IcebergAccessDelegation.of(requestCredential, false))
        ? injectCredentialConfig(identifier, withoutRemoteCredentials, privilege)
        : withoutRemoteCredentials;
  }

  /**
   * Decides whether this server's signer config goes into a table response.
   *
   * <p>Signing on a federated catalog is proxied to the remote catalog's signer ({@link
   * #remoteSign}), which holds the storage credentials. Unlike vended credentials it does not need
   * a credential provider of this catalog covering the table location, so the base class check,
   * which requires one, would never add the signer config here and clients would not sign at all.
   *
   * @param loadTableResponse the table response
   * @param accessDelegation the access delegation the client requested
   * @return {@code true} when the client asked for remote signing and the table is on object
   *     storage
   */
  @Override
  protected boolean shouldGenerateRemoteSign(
      LoadTableResponse loadTableResponse, IcebergAccessDelegation accessDelegation) {
    return remoteSignApplies(loadTableResponse.tableMetadata().location(), accessDelegation);
  }

  @VisibleForTesting
  static boolean remoteSignApplies(String location, IcebergAccessDelegation accessDelegation) {
    if (!accessDelegation.requestRemoteSigning()) {
      return false;
    }
    validateCredentialLocation(location);
    return !isLocalOrHdfsLocation(location);
  }

  /**
   * Adds this server's signer configuration when the client asked for remote signing. Signing
   * requests then reach {@link #remoteSign}, which proxies them to the remote catalog's signer.
   */
  private LoadTableResponse withRemoteSigning(
      TableIdentifier identifier,
      LoadTableResponse response,
      IcebergAccessDelegation accessDelegation) {
    return shouldGenerateRemoteSign(response, accessDelegation)
        ? injectRemoteSigningConfig(identifier, response)
        : response;
  }

  private LoadTableResponse rewriteRemoteLoadTable(
      TableIdentifier identifier, LoadTableResponse upstream) {
    return IcebergRESTUtils.rewriteLoadTableCredentials(
        catalogCredentialManager.catalogName(), identifier, withoutRemoteSignerConfig(upstream));
  }

  /**
   * Removes the remote catalog's remote-signing config from a remote table response, so a client
   * never signs against the remote catalog. Without this, a client sends its sign requests straight
   * to the remote catalog's signer, at an address it may not resolve (Lakekeeper advertises its
   * in-cluster base URI) and around this server's authorization.
   *
   * @param upstream the table response returned by the remote catalog
   * @return the response without {@link #REMOTE_SIGNER_CONFIG_KEYS}, or {@code upstream} itself
   *     when it carries none of them
   */
  @VisibleForTesting
  static LoadTableResponse withoutRemoteSignerConfig(LoadTableResponse upstream) {
    Map<String, String> config = upstream.config();
    if (config == null || config.keySet().stream().noneMatch(REMOTE_SIGNER_CONFIG_KEYS::contains)) {
      return upstream;
    }
    LoadTableResponse.Builder builder =
        LoadTableResponse.builder()
            .withTableMetadata(upstream.tableMetadata())
            .addAllConfig(Maps.filterKeys(config, key -> !REMOTE_SIGNER_CONFIG_KEYS.contains(key)));
    if (upstream.credentials() != null) {
      builder.addAllCredentials(upstream.credentials());
    }
    return builder.build();
  }

  /**
   * Federation-aware {@code updateTable}: applies the update against the underlying (remote)
   * catalog, including the staged-create path used by federated table creation.
   */
  private LoadTableResponse tableUpdateInternal(TableIdentifier ident, UpdateTableRequest request) {
    if (isCreate(request) && getCatalog() instanceof RESTCatalog) {
      // Staged-create commit against a remote REST catalog. The remote catalog already holds the
      // staged table from the create that opened this transaction, so forward the commit as-is and
      // let it finalize the table. Rebuilding the commit as a fresh create (the branch below) would
      // re-run create-time validation upstream, which fails once the staged write has produced data
      // files: Lakekeeper requires the location of a table it creates to be empty.
      return proxyTableUpdate(ident, request);
    }
    if (isCreate(request)) {
      validateStagedCreateUpdates(request);
      // this is a hacky way to get TableOperations for an uncommitted table
      Optional<Integer> formatVersion =
          request.updates().stream()
              .filter(update -> update instanceof MetadataUpdate.UpgradeFormatVersion)
              .map(update -> ((MetadataUpdate.UpgradeFormatVersion) update).formatVersion())
              .findFirst();

      Schema schema =
          request.updates().stream()
              .filter(update -> update instanceof MetadataUpdate.AddSchema)
              .map(update -> ((MetadataUpdate.AddSchema) update).schema())
              .findFirst()
              .orElse(EMPTY_SCHEMA);

      Catalog.TableBuilder tableBuilder = getCatalog().buildTable(ident, schema);

      TableMetadata.Builder changedMetadata =
          formatVersion.map(TableMetadata::buildFromEmpty).orElse(TableMetadata.buildFromEmpty());
      request.updates().forEach(update -> update.applyTo(changedMetadata));

      TableMetadata changedTableMeta = changedMetadata.build();
      tableBuilder.withPartitionSpec(changedTableMeta.spec());
      tableBuilder.withSortOrder(changedTableMeta.sortOrder());
      tableBuilder.withLocation(changedTableMeta.location());
      tableBuilder.withProperty(FORMAT_VERSION, String.valueOf(changedTableMeta.formatVersion()));
      tableBuilder.withProperties(changedTableMeta.properties());

      Transaction transaction = tableBuilder.createOrReplaceTransaction();
      if (transaction instanceof BaseTransaction) {
        BaseTransaction baseTransaction = (BaseTransaction) transaction;

        return LoadTableResponse.builder()
            .withTableMetadata(create(baseTransaction, request))
            .build();
      } else {
        throw new IllegalStateException(
            "Cannot wrap catalog that does not produce BaseTransaction");
      }

    } else {
      validateSchemaUpdates(ident, request);
      return CatalogHandlers.updateTable(getCatalog(), ident, request);
    }
  }

  /**
   * Forwards a table commit to the remote REST catalog verbatim, so the remote catalog applies the
   * requirements and updates itself. Used for the staged-create commit, which the remote catalog
   * must resolve against the table it staged rather than treat as a new create.
   */
  private LoadTableResponse proxyTableUpdate(
      TableIdentifier identifier, UpdateTableRequest request) {
    RESTCatalog restCatalog = (RESTCatalog) getCatalog();
    String tablePath =
        ResourcePaths.forCatalogProperties(Maps.newHashMap(restCatalog.properties()))
            .table(identifier);
    return callRemoteCatalog(
        restCatalog,
        String.format("committing table: %s", identifier),
        client ->
            client.post(
                tablePath,
                request,
                LoadTableResponse.class,
                Collections.emptyMap(),
                ErrorHandlers.tableCommitHandler()));
  }

  private static boolean isCreate(UpdateTableRequest request) {
    boolean isCreate =
        request.requirements().stream()
            .anyMatch(UpdateRequirement.AssertTableDoesNotExist.class::isInstance);

    if (isCreate) {
      List<UpdateRequirement> invalidRequirements =
          request.requirements().stream()
              .filter(req -> !(req instanceof UpdateRequirement.AssertTableDoesNotExist))
              .collect(Collectors.toList());
      Preconditions.checkArgument(
          invalidRequirements.isEmpty(), "Invalid create requirements: %s", invalidRequirements);
    }

    return isCreate;
  }

  private static TableMetadata create(BaseTransaction baseTransaction, UpdateTableRequest request) {
    // the only valid requirement is that the table will be created
    TableOperations ops = baseTransaction.underlyingOps();
    request.requirements().forEach(requirement -> requirement.validate(ops.current()));

    TableMetadata.Builder builder = TableMetadata.buildFrom(baseTransaction.currentMetadata());
    request
        .updates()
        .forEach(
            update -> {
              if (shouldApplyMetadataUpdateAfterBuilder(update)) {
                update.applyTo(builder);
              }
            });

    // create transactions do not retry. if the table exists, retrying is not a solution
    ops.commit(null, builder.build());

    return ops.current();
  }

  /**
   * Returns {@code false} for updates already reflected through {@link Catalog.TableBuilder} during
   * staged create; those must not be applied again on {@link TableMetadata.Builder}.
   */
  @VisibleForTesting
  static boolean shouldApplyMetadataUpdateAfterBuilder(MetadataUpdate update) {
    if (update instanceof MetadataUpdate.UpgradeFormatVersion) {
      return false;
    }

    if (update instanceof MetadataUpdate.AddSchema) {
      return false;
    }

    if (update instanceof MetadataUpdate.SetCurrentSchema) {
      return false;
    }

    if (update instanceof MetadataUpdate.RemoveSchemas) {
      return false;
    }

    if (update instanceof MetadataUpdate.SetLocation) {
      return false;
    }

    if (update instanceof MetadataUpdate.SetProperties) {
      return false;
    }

    if (update instanceof MetadataUpdate.RemoveProperties) {
      return false;
    }

    if (update instanceof MetadataUpdate.AddSortOrder) {
      return false;
    }

    if (update instanceof MetadataUpdate.SetDefaultSortOrder) {
      return false;
    }

    if (update instanceof MetadataUpdate.AddPartitionSpec) {
      return false;
    }

    if (update instanceof MetadataUpdate.SetDefaultPartitionSpec) {
      return false;
    }

    if (update instanceof MetadataUpdate.RemovePartitionSpecs) {
      return false;
    }

    return true;
  }

  /** A version of a table that was loaded, with the ETag that the remote catalog gave it. */
  private static final class LoadedVersion {
    private final String etag;
    private final TableVersion version;

    private LoadedVersion(String etag, TableVersion version) {
      this.etag = etag;
      this.version = version;
    }

    private int columnCount() {
      return 1 + TypeUtil.indexById(version.schema().asStruct()).size();
    }
  }
}
