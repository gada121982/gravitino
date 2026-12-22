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
package org.apache.gravitino.iceberg.service.restriction;

import java.security.Principal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.UserGroup;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.AccessControlDispatcher;
import org.apache.gravitino.authorization.User;
import org.apache.gravitino.exceptions.NoSuchGroupException;
import org.apache.gravitino.exceptions.NoSuchUserException;
import org.apache.gravitino.iceberg.common.utils.IcebergIdentifierUtils;
import org.apache.gravitino.listener.api.event.IcebergRequestContext;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.ColumnMaskContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyDispatcher;
import org.apache.gravitino.policy.RowFilterContent;
import org.apache.gravitino.policy.sql.RestrictedSqlExpressionParserFacade;
import org.apache.gravitino.policy.sql.SqlDefinition;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.restrictions.ReadRestrictions;
import org.apache.iceberg.rest.restrictions.ReadRestrictionsParser;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Loads tag-selected Gravitino policies into experimental Iceberg read restrictions. */
public final class ExperimentalIcebergReadRestrictionLoader
    implements IcebergReadRestrictionLoader {
  private static final Logger LOG =
      LoggerFactory.getLogger(ExperimentalIcebergReadRestrictionLoader.class);
  private static final String OWN_PACKAGE =
      ExperimentalIcebergReadRestrictionLoader.class.getPackage().getName() + ".";
  private static final String UNKNOWN_ROLE =
      "Role {} named by a read-restriction policy does not exist in metalake {}";

  /** Creates the service-loaded read-restriction loader. */
  public ExperimentalIcebergReadRestrictionLoader() {}

  @Override
  public boolean enabled() {
    return GravitinoEnv.getInstance().internalPolicyDispatcher() != null;
  }

  @Override
  public Result load(
      IcebergRequestContext context, TableIdentifier tableIdentifier, LoadTableResponse response) {
    GravitinoEnv environment = GravitinoEnv.getInstance();
    PolicyDispatcher policyDispatcher = environment.internalPolicyDispatcher();
    AccessControlDispatcher accessControlDispatcher = environment.internalAccessControlDispatcher();
    if (policyDispatcher == null) {
      return Result.of(response, Optional.empty());
    }
    if (accessControlDispatcher == null) {
      throw new IllegalStateException(
          "Iceberg read restrictions require authorization; set gravitino.authorization.enable=true");
    }

    // The Iceberg REST prefix may be metalake-qualified ("{metalake}.{catalog}"), so resolve
    // policies against the metalake and catalog the request addressed. The raw prefix is not a
    // catalog name, and the server-configured metalake is only the fallback for a bare prefix.
    String metalake = context.metalakeName();
    String catalogName = context.simpleCatalogName();
    NameIdentifier tableName =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(
            metalake, catalogName, tableIdentifier, HierarchicalSchemaUtil.schemaSeparator());
    NameIdentifierUtil.checkMetadataObjectName(
        NameIdentifierUtil.ofMetalake(metalake), Entity.EntityType.METALAKE);
    NameIdentifierUtil.checkMetadataObjectName(
        NameIdentifierUtil.ofCatalog(metalake, catalogName), Entity.EntityType.CATALOG);
    NameIdentifierUtil.checkMetadataObjectName(
        NameIdentifierUtil.ofSchema(metalake, catalogName, tableName.namespace().level(2)),
        Entity.EntityType.SCHEMA);
    Schema schema = response.tableMetadata().schema();
    MetadataObject table = NameIdentifierUtil.toMetadataObject(tableName, Entity.EntityType.TABLE);
    List<MetadataObject> objects = new ArrayList<>();
    Map<Integer, MetadataObject> columns = new LinkedHashMap<>();
    for (Types.NestedField field : schema.columns()) {
      NameIdentifier columnName =
          NameIdentifierUtil.ofColumn(
              metalake,
              catalogName,
              tableName.namespace().level(2),
              tableName.name(),
              field.name());
      MetadataObject column =
          NameIdentifierUtil.toMetadataObject(columnName, Entity.EntityType.COLUMN);
      objects.add(column);
      columns.put(field.fieldId(), column);
    }
    // Checking a column loads the table, and that load also covers the table object when it comes
    // later. With the table first, the source catalog would be asked for it twice.
    objects.add(table);
    Map<MetadataObject, PolicyEntity[]> policies =
        policyDispatcher.listPolicyInfosForMetadataObjects(metalake, objects);
    PolicyEntity[] rowPolicies = policies.get(table);
    Map<Integer, PolicyEntity[]> maskPolicies = new LinkedHashMap<>();
    columns.forEach((fieldId, column) -> maskPolicies.put(fieldId, policies.get(column)));

    IdentityBindingContext bindingContext =
        new IdentityBindingContext(context.userName(), metalake, accessControlDispatcher);
    ReadRestrictions restrictions =
        resolveForLoad(rowPolicies, maskPolicies, schema, bindingContext);
    if (restrictions.isEmpty()) {
      return Result.of(response, Optional.empty());
    }

    LoadTableResponse.Builder builder =
        copyResponseBuilder(response, response.tableMetadata()).withReadRestrictions(restrictions);
    String signature = ReadRestrictionsParser.toJson(restrictions);
    return Result.of(builder.build(), Optional.of(signature));
  }

  @Override
  public LoadTableResponse preserveSnapshotFilteredFields(
      LoadTableResponse original, LoadTableResponse filtered) {
    if (original == filtered) {
      return filtered;
    }
    return copyResponseBuilder(original, filtered.tableMetadata()).build();
  }

  static ReadRestrictions resolve(
      PolicyEntity[] tablePolicies,
      Map<Integer, PolicyEntity[]> columnPolicies,
      Schema schema,
      IcebergReadRestrictionConverter.BindingContext bindingContext) {
    List<SqlDefinition> rowFilters = resolveRowFilters(tablePolicies, schema, bindingContext);
    Map<Integer, SqlDefinition> columnMasks =
        resolveColumnMasks(columnPolicies, schema, bindingContext);
    return IcebergReadRestrictionConverter.convert(rowFilters, columnMasks, schema, bindingContext);
  }

  static ReadRestrictions resolveForLoad(
      PolicyEntity[] tablePolicies,
      Map<Integer, PolicyEntity[]> columnPolicies,
      Schema schema,
      IcebergReadRestrictionConverter.BindingContext bindingContext) {
    try {
      return resolve(tablePolicies, columnPolicies, schema, bindingContext);
    } catch (RuntimeException exception) {
      String reason = ownReason(exception);
      if (reason != null) {
        // A policy that cannot be applied to this table is a mistake in the policy, not a server
        // fault. Keep the exception type and the reason: the load is then answered with 400,
        // which tells the reader which policy to have fixed, and which Iceberg REST clients do
        // not retry the way they retry a 5xx. The cause is logged, not chained, because the error
        // response may carry the stack trace and a parser message can quote the expression.
        LOG.warn("Cannot apply Iceberg read restrictions", exception);
        throw new IllegalArgumentException(
            "Cannot apply read restrictions to the requested table: " + reason);
      }
      LOG.error("Failed to resolve Iceberg read restrictions", exception);
      throw new IllegalStateException(
          "Unable to resolve read restrictions for the requested table");
    }
  }

  /**
   * Returns the distinct effective row filters of the table's row-filter policies, each bound to
   * the request's identity. The converter combines them with AND: every policy is a separate
   * constraint that a row must meet, so a second policy can only narrow what is read, never widen
   * it. Two policies that are the same once bound count once, and a filter that binds to TRUE for
   * this identity (for example {@code is_role_member} of a role the user holds) is left out.
   * Filters whose conjunction keeps no row, such as {@code region = 'north'} and {@code region =
   * 'south'}, read as an empty table rather than fail the load.
   */
  private static List<SqlDefinition> resolveRowFilters(
      PolicyEntity[] policies,
      Schema schema,
      IcebergReadRestrictionConverter.BindingContext bindingContext) {
    Map<String, SqlDefinition> distinct = new LinkedHashMap<>();
    for (PolicyEntity policy : policies) {
      if (policy.policyType() != Policy.BuiltInType.ROW_FILTER) {
        continue;
      }
      String target = "Row-filter policy '" + policy.name() + "'";
      SqlDefinition program;
      try {
        program =
            RestrictedSqlExpressionParserFacade.parseRowFilter(
                ((RowFilterContent) policy.content()).expression());
      } catch (IllegalArgumentException exception) {
        throw invalidExpression(target, exception);
      }
      ReadRestrictions resolved;
      try {
        resolved =
            IcebergReadRestrictionConverter.convert(
                Optional.of(program), Collections.emptyMap(), schema, bindingContext);
      } catch (IllegalArgumentException exception) {
        throw notApplicable(target, exception);
      }
      if (resolved.isEmpty()) {
        continue;
      }
      distinct.putIfAbsent(ReadRestrictionsParser.toJson(resolved), program);
    }
    return new ArrayList<>(distinct.values());
  }

  private static Map<Integer, SqlDefinition> resolveColumnMasks(
      Map<Integer, PolicyEntity[]> policiesByField,
      Schema schema,
      IcebergReadRestrictionConverter.BindingContext bindingContext) {
    Map<Integer, SqlDefinition> resolvedMasks = new HashMap<>();
    List<Integer> fieldIds = new ArrayList<>(policiesByField.keySet());
    Collections.sort(fieldIds);
    for (Integer fieldId : fieldIds) {
      Map<String, SqlDefinition> distinct = new LinkedHashMap<>();
      Map<String, String> policyNames = new LinkedHashMap<>();
      for (PolicyEntity policy : policiesByField.get(fieldId)) {
        if (policy.policyType() != Policy.BuiltInType.COLUMN_MASK) {
          continue;
        }
        String target = "Column-mask policy '" + policy.name() + "' on " + column(schema, fieldId);
        SqlDefinition program;
        try {
          program =
              RestrictedSqlExpressionParserFacade.parseColumnMask(
                  ((ColumnMaskContent) policy.content()).expression());
        } catch (IllegalArgumentException exception) {
          throw invalidExpression(target, exception);
        }
        ReadRestrictions resolved;
        try {
          resolved =
              IcebergReadRestrictionConverter.convert(
                  Optional.empty(),
                  Collections.singletonMap(fieldId, program),
                  schema,
                  bindingContext);
        } catch (IllegalArgumentException exception) {
          throw notApplicable(target, exception);
        }
        if (resolved.isEmpty()) {
          continue;
        }
        String signature = ReadRestrictionsParser.toJson(resolved);
        distinct.putIfAbsent(signature, program);
        policyNames.putIfAbsent(signature, policy.name());
      }
      if (distinct.size() > 1) {
        throw new IllegalArgumentException(
            "Conflicting column-mask policies apply to "
                + column(schema, fieldId)
                + ": "
                + quoted(policyNames.values())
                + "; only one distinct effective column-mask is supported per column");
      }
      distinct.values().stream().findFirst().ifPresent(mask -> resolvedMasks.put(fieldId, mask));
    }
    return resolvedMasks;
  }

  /**
   * A policy whose stored expression no longer parses. The parser's message can quote the
   * expression, so it is kept as the cause only and is not part of the reason.
   */
  private static IllegalArgumentException invalidExpression(
      String target, IllegalArgumentException cause) {
    return new IllegalArgumentException(
        target + " cannot be applied: its expression is not valid restricted-sql-v1", cause);
  }

  /** A policy that parses but cannot be bound to this table or converted for it. */
  private static IllegalArgumentException notApplicable(
      String target, IllegalArgumentException cause) {
    String reason = ownReason(cause);
    return new IllegalArgumentException(
        target
            + " cannot be applied: "
            + (reason == null ? "its expression cannot be applied to this table" : reason),
        cause);
  }

  /**
   * Returns the message of a failure that this package raised itself, or null for any other
   * failure. Messages written here name policies, columns, types and functions, never literal
   * values of a policy expression. A failure raised elsewhere (the JDK, Iceberg, the store) can
   * quote such a value or describe a server fault, so its message is never shown to the caller.
   */
  @Nullable
  private static String ownReason(RuntimeException exception) {
    if (exception.getClass() != IllegalArgumentException.class || exception.getMessage() == null) {
      return null;
    }
    StackTraceElement[] trace = exception.getStackTrace();
    return trace.length > 0 && trace[0].getClassName().startsWith(OWN_PACKAGE)
        ? exception.getMessage()
        : null;
  }

  private static String column(Schema schema, int fieldId) {
    Types.NestedField field = schema.findField(fieldId);
    return field == null ? "field " + fieldId : "column '" + field.name() + "'";
  }

  private static String quoted(Collection<String> names) {
    return names.stream().map(name -> "'" + name + "'").collect(Collectors.joining(", "));
  }

  private static LoadTableResponse.Builder copyResponseBuilder(
      LoadTableResponse response, TableMetadata metadata) {
    LoadTableResponse.Builder builder = LoadTableResponse.builder().withTableMetadata(metadata);
    if (response.config() != null) {
      builder.addAllConfig(response.config());
    }
    if (response.credentials() != null) {
      builder.addAllCredentials(response.credentials());
    }
    if (response.remoteSigningConfig() != null) {
      builder.withRemoteSigningConfig(response.remoteSigningConfig());
    }
    if (response.labels() != null) {
      builder.withLabels(response.labels());
    }
    return builder;
  }

  static final class IdentityBindingContext
      implements IcebergReadRestrictionConverter.BindingContext {
    private final String userName;
    private final String metalake;
    private final AccessControlDispatcher accessControlDispatcher;
    private final Optional<Set<String>> groups;
    private final Map<String, Optional<Boolean>> memberships = new HashMap<>();
    private final Map<String, Optional<Boolean>> roleMemberships = new HashMap<>();
    // Roles granted directly to the user; null until the first role lookup of this request.
    private Optional<Set<String>> grantedRoles;

    IdentityBindingContext(
        String userName, String metalake, AccessControlDispatcher accessControlDispatcher) {
      this.userName = userName;
      this.metalake = metalake;
      this.accessControlDispatcher = accessControlDispatcher;
      this.groups = snapshotGroups(userName);
    }

    @Override
    public String sessionUser() {
      return userName;
    }

    @Override
    public Optional<Boolean> groupMembership(String group) {
      return memberships.computeIfAbsent(group, this::resolveGroupMembership);
    }

    private Optional<Boolean> resolveGroupMembership(String group) {
      if (!groups.isPresent() || accessControlDispatcher == null) {
        return Optional.empty();
      }
      try {
        if (accessControlDispatcher.getGroup(metalake, group) == null) {
          return Optional.empty();
        }
        return Optional.of(groups.get().contains(group));
      } catch (NoSuchGroupException exception) {
        return Optional.empty();
      } catch (RuntimeException exception) {
        LOG.warn(
            "Failed to resolve group {} in metalake {} for Iceberg read restrictions",
            group,
            metalake,
            exception);
        return Optional.empty();
      }
    }

    @Override
    public Optional<Boolean> roleMembership(String role) {
      return roleMemberships.computeIfAbsent(role, this::resolveRoleMembership);
    }

    private Optional<Boolean> resolveRoleMembership(String role) {
      if (accessControlDispatcher == null) {
        return Optional.empty();
      }
      try {
        // An unknown role is unresolved, not FALSE: a policy naming a dropped or misspelled role
        // must fail the load instead of silently selecting the non-member branch.
        // The caller is not told which role: its name is a literal of the policy expression. It
        // is logged here so whoever owns the policy can find it.
        // Only existence matters here: getRole would also load every privilege of the role.
        if (!accessControlDispatcher.roleExists(metalake, role)) {
          LOG.warn(UNKNOWN_ROLE, role, metalake);
          return Optional.empty();
        }
        return grantedRoles().map(granted -> granted.contains(role));
      } catch (RuntimeException exception) {
        LOG.warn(
            "Failed to resolve role {} in metalake {} for Iceberg read restrictions",
            role,
            metalake,
            exception);
        return Optional.empty();
      }
    }

    private Optional<Set<String>> grantedRoles() {
      if (grantedRoles == null) {
        grantedRoles = loadGrantedRoles();
      }
      return grantedRoles;
    }

    private Optional<Set<String>> loadGrantedRoles() {
      try {
        User user = accessControlDispatcher.getUser(metalake, userName);
        if (user == null) {
          return Optional.empty();
        }
        List<String> roles = user.roles();
        return Optional.of(
            roles == null
                ? Collections.emptySet()
                : Collections.unmodifiableSet(new HashSet<>(roles)));
      } catch (NoSuchUserException exception) {
        return Optional.empty();
      }
    }

    private static Optional<Set<String>> snapshotGroups(String userName) {
      Principal principal = PrincipalUtils.getCurrentPrincipal();
      if (!(principal instanceof UserPrincipal) || !userName.equals(principal.getName())) {
        return Optional.empty();
      }
      Set<String> result = new HashSet<>();
      for (UserGroup group : ((UserPrincipal) principal).getGroups()) {
        result.add(group.getGroupName());
      }
      return Optional.of(Collections.unmodifiableSet(result));
    }
  }
}
