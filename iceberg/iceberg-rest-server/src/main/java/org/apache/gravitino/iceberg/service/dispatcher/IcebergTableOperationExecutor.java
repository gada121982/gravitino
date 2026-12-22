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

package org.apache.gravitino.iceberg.service.dispatcher;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.auth.AuthConstants;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.credential.CredentialPrivilege;
import org.apache.gravitino.iceberg.common.utils.IcebergIdentifierUtils;
import org.apache.gravitino.iceberg.service.CatalogWrapperForREST;
import org.apache.gravitino.iceberg.service.IcebergAccessDelegation;
import org.apache.gravitino.iceberg.service.IcebergCatalogWrapperManager;
import org.apache.gravitino.iceberg.service.TableVersion;
import org.apache.gravitino.iceberg.service.cleanup.IcebergCleanupJob;
import org.apache.gravitino.iceberg.service.cleanup.IcebergCleanupManager;
import org.apache.gravitino.listener.api.event.IcebergRequestContext;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.server.authorization.MetadataAuthzHelper;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.FetchScanTasksRequest;
import org.apache.iceberg.rest.requests.PlanTableScanRequest;
import org.apache.iceberg.rest.requests.RemoteSignRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.FetchScanTasksResponse;
import org.apache.iceberg.rest.responses.ListTablesResponse;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.PlanTableScanResponse;
import org.apache.iceberg.rest.responses.RemoteSignResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IcebergTableOperationExecutor implements IcebergTableOperationDispatcher {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergTableOperationExecutor.class);

  private static final Set<String> WRITE_HTTP_METHODS = Set.of("PUT", "POST", "DELETE", "PATCH");

  private final IcebergCatalogWrapperManager icebergCatalogWrapperManager;
  private final Optional<IcebergCleanupManager> cleanupManager;

  public IcebergTableOperationExecutor(
      IcebergCatalogWrapperManager icebergCatalogWrapperManager,
      Optional<IcebergCleanupManager> cleanupManager) {
    this.icebergCatalogWrapperManager = icebergCatalogWrapperManager;
    this.cleanupManager = cleanupManager;
  }

  @Override
  public LoadTableResponse createTable(
      IcebergRequestContext context, Namespace namespace, CreateTableRequest createTableRequest) {
    TableEntity.NAME.validate(createTableRequest.name(), Entity.EntityType.TABLE);
    IcebergColumnFieldValidator.validateSchema(createTableRequest.schema());
    IcebergCleanupHelper.rejectIfBeingPurged(
        cleanupManager,
        context.metalakeName(),
        context.simpleCatalogName(),
        namespace,
        createTableRequest.name());

    String authenticatedUser = context.userName();
    if (!AuthConstants.ANONYMOUS_USER.equals(authenticatedUser)) {
      String existingOwner = createTableRequest.properties().get(IcebergConstants.OWNER);

      // Override the owner as the authenticated user if different from authenticated user
      if (!authenticatedUser.equals(existingOwner)) {
        Map<String, String> properties = new HashMap<>(createTableRequest.properties());
        properties.put(IcebergConstants.OWNER, authenticatedUser);
        LOG.debug(
            "Overriding table owner from '{}' to authenticated user: '{}'",
            existingOwner,
            authenticatedUser);

        // CreateTableRequest is immutable, so we need to rebuild it with modified properties
        CreateTableRequest.Builder builder =
            CreateTableRequest.builder()
                .withName(createTableRequest.name())
                .withSchema(createTableRequest.schema())
                .withPartitionSpec(createTableRequest.spec())
                .withWriteOrder(createTableRequest.writeOrder())
                .withLocation(createTableRequest.location())
                .setProperties(properties);

        // Preserve the stageCreate flag when rebuilding the request
        if (createTableRequest.stageCreate()) {
          builder.stageCreate();
        }

        createTableRequest = builder.build();
      }
    }

    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .createTable(namespace, createTableRequest, context.accessDelegation());
  }

  @Override
  public LoadTableResponse updateTable(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      UpdateTableRequest updateTableRequest) {
    if (updateTableRequest.requirements().stream()
        .anyMatch(UpdateRequirement.AssertTableDoesNotExist.class::isInstance)) {
      TableEntity.NAME.validate(tableIdentifier.name(), Entity.EntityType.TABLE);
    }
    IcebergColumnFieldValidator.validateUpdate(updateTableRequest);
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .updateTable(
            tableIdentifier,
            IcebergOwnerPropertyGuard.protect(updateTableRequest, context.userName()));
  }

  @Override
  public void dropTable(
      IcebergRequestContext context, TableIdentifier tableIdentifier, boolean purgeRequested) {
    CatalogWrapperForREST wrapper =
        icebergCatalogWrapperManager.getCatalogWrapper(context.catalogName());
    if (!purgeRequested) {
      wrapper.dropTable(tableIdentifier);
      return;
    }

    // Async cleanup is opt-in per request and only wired in auxiliary mode; otherwise purge inline.
    if (!context.asyncPurge() || !wrapper.supportsAsyncPurge()) {
      wrapper.purgeTable(tableIdentifier);
      return;
    }

    // Async purge needs the cleanup manager, which only exists in auxiliary mode. A request may
    // still ask for async purge in standalone mode (empty manager); there is no async engine to
    // enqueue into, so we fall back to synchronous purge rather than fail the request.
    cleanupManager.ifPresentOrElse(
        manager -> {
          // Read the metadata location before dropping the catalog entry, then enqueue the job. The
          // job deletes only files reachable from this old metadata, so a table recreated at the
          // same name (with fresh metadata) is never touched.
          TableMetadata metadata = wrapper.loadTableMetadata(tableIdentifier);
          wrapper.dropTable(tableIdentifier);
          manager.addJob(
              new IcebergCleanupJob(
                  0L,
                  IcebergCleanupHelper.catalogId(
                      context.metalakeName(), context.simpleCatalogName()),
                  tableIdentifier.namespace().toString(),
                  tableIdentifier.name(),
                  metadata.metadataFileLocation(),
                  wrapper.fileIOImpl(),
                  wrapper.fileIOProperties(),
                  context.userName()));
        },
        () -> wrapper.purgeTable(tableIdentifier));
  }

  @Override
  public LoadTableResponse loadTable(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    IcebergAccessDelegation accessDelegation = context.accessDelegation();
    CredentialPrivilege privilege =
        accessDelegation.requestVendedCredentials()
            ? getCredentialPrivilege(context, tableIdentifier)
            : CredentialPrivilege.READ; // unused unless vended credentials are injected

    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .loadTable(tableIdentifier, accessDelegation, privilege);
  }

  @Override
  public ListTablesResponse listTable(IcebergRequestContext context, Namespace namespace) {
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .listTable(namespace);
  }

  @Override
  public boolean tableExists(IcebergRequestContext context, TableIdentifier tableIdentifier) {
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .tableExists(tableIdentifier);
  }

  @Override
  public void renameTable(IcebergRequestContext context, RenameTableRequest renameTableRequest) {
    TableEntity.NAME.validate(renameTableRequest.destination().name(), Entity.EntityType.TABLE);
    icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .renameTable(renameTableRequest);
  }

  @Override
  public LoadCredentialsResponse getTableCredentials(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    CredentialPrivilege privilege = getCredentialPrivilege(context, tableIdentifier);
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .getTableCredentials(tableIdentifier, privilege);
  }

  @Override
  public RemoteSignResponse remoteSign(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      RemoteSignRequest remoteSignRequest) {
    CredentialPrivilege privilege = getRemoteSignPrivilege(remoteSignRequest.method());

    // Signing a write must require a write privilege. The endpoint's own
    // @AuthorizationExpression mirrors loadTable, so select_table alone satisfies it — fine for
    // signing a GET, wrong for a PUT. Without this check the caller obtains a signed URL, writes
    // the object, and is only stopped at commit, leaving the bytes in the bucket for the client to
    // clean up voluntarily.
    //
    // This cannot live in the annotation: annotations are static, and the HTTP method being signed
    // arrives in the request body.
    if (CredentialPrivilege.WRITE.equals(privilege)) {
      checkRemoteSignWriteAccess(context, tableIdentifier, remoteSignRequest.method());
    }

    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .remoteSign(tableIdentifier, remoteSignRequest, privilege);
  }

  private static void checkRemoteSignWriteAccess(
      IcebergRequestContext context, TableIdentifier tableIdentifier, String method) {
    NameIdentifier identifier = toGravitinoIdentifier(context, tableIdentifier);
    boolean allowed =
        MetadataAuthzHelper.checkAccess(
            identifier,
            Entity.EntityType.TABLE,
            AuthorizationExpressionConstants.ICEBERG_REMOTE_SIGN_WRITE_AUTHORIZATION_EXPRESSION);
    if (!allowed) {
      LOG.warn(
          "Refusing to sign {} for Iceberg table {}: caller lacks write privilege",
          method,
          identifier);
      throw new ForbiddenException(
          "Not authorized to sign a %s request for table %s: write privilege required",
          method, identifier);
    }
  }

  private static CredentialPrivilege getCredentialPrivilege(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    boolean writable =
        MetadataAuthzHelper.checkAccess(
            toGravitinoIdentifier(context, tableIdentifier),
            Entity.EntityType.TABLE,
            AuthorizationExpressionConstants.FILTER_MODIFY_TABLE_AUTHORIZATION_EXPRESSION);

    return writable ? CredentialPrivilege.WRITE : CredentialPrivilege.READ;
  }

  private static NameIdentifier toGravitinoIdentifier(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    return IcebergIdentifierUtils.toGravitinoTableIdentifier(
        context.metalakeName(),
        context.simpleCatalogName(),
        tableIdentifier,
        HierarchicalSchemaUtil.schemaSeparator());
  }

  private static CredentialPrivilege getRemoteSignPrivilege(String method) {
    String normalizedMethod = StringUtils.trimToEmpty(method).toUpperCase(Locale.ROOT);
    return WRITE_HTTP_METHODS.contains(normalizedMethod)
        ? CredentialPrivilege.WRITE
        : CredentialPrivilege.READ;
  }

  @Override
  public PlanTableScanResponse planTableScan(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      PlanTableScanRequest scanRequest) {
    CredentialPrivilege privilege = CredentialPrivilege.READ;
    if (context.requestCredentialVending()) {
      privilege = getCredentialPrivilege(context, tableIdentifier);
    }
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .planTableScan(tableIdentifier, scanRequest, context.requestCredentialVending(), privilege);
  }

  @Override
  public FetchScanTasksResponse fetchScanTasks(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      FetchScanTasksRequest request) {
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .fetchScanTasks(tableIdentifier, request);
  }

  @Override
  public Optional<String> getTableMetadataLocation(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .getTableMetadataLocation(tableIdentifier);
  }

  @Override
  public Optional<TableVersion> getUnchangedTableVersion(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .unchangedVersion(tableIdentifier);
  }
}
