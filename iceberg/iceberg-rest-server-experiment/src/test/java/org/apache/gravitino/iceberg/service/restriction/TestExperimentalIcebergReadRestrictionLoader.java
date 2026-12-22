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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.AccessControlDispatcher;
import org.apache.gravitino.authorization.Group;
import org.apache.gravitino.exceptions.IllegalNameIdentifierException;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.gravitino.iceberg.service.provider.IcebergConfigProvider;
import org.apache.gravitino.listener.api.event.IcebergRequestContext;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.policy.PolicyDispatcher;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.iceberg.Labels;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.BoundLiteralPredicate;
import org.apache.iceberg.expressions.BoundPredicate;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ExpressionParser;
import org.apache.iceberg.expressions.ExpressionVisitors;
import org.apache.iceberg.rest.RemoteSigningConfig;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.restrictions.ReadRestrictions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** Tests effective policy resolution into one load-table read restriction. */
public class TestExperimentalIcebergReadRestrictionLoader {

  private static final String METALAKE = "metalake";
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "region", Types.StringType.get()),
          Types.NestedField.optional(3, "owner", Types.StringType.get()));

  @Test
  void testServiceLoaderDiscoversExperimentalImplementation() {
    assertInstanceOf(
        ExperimentalIcebergReadRestrictionLoader.class, IcebergReadRestrictionLoader.load());
  }

  @Test
  void testEnabledWithPolicyDispatcherEvenWhenAuthorizationIsDisabled() throws Exception {
    GravitinoEnv environment = GravitinoEnv.getInstance();
    PolicyDispatcher original = environment.internalPolicyDispatcher();
    AccessControlDispatcher originalAccessControl = environment.internalAccessControlDispatcher();
    ExperimentalIcebergReadRestrictionLoader loader =
        new ExperimentalIcebergReadRestrictionLoader();
    try {
      FieldUtils.writeField(environment, "internalPolicyDispatcher", null, true);
      FieldUtils.writeField(environment, "internalAccessControlDispatcher", null, true);
      assertFalse(loader.enabled());

      FieldUtils.writeField(
          environment, "internalPolicyDispatcher", mock(PolicyDispatcher.class), true);
      assertTrue(loader.enabled());

      FieldUtils.writeField(
          environment,
          "internalAccessControlDispatcher",
          mock(AccessControlDispatcher.class),
          true);
      assertTrue(loader.enabled());

      FieldUtils.writeField(environment, "internalPolicyDispatcher", null, true);
      assertFalse(loader.enabled());
    } finally {
      FieldUtils.writeField(environment, "internalPolicyDispatcher", original, true);
      FieldUtils.writeField(
          environment, "internalAccessControlDispatcher", originalAccessControl, true);
    }
  }

  @Test
  void testPreservesOptionalFieldsAfterSnapshotFiltering() {
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), "s3://bucket/table", Collections.emptyMap());
    RemoteSigningConfig remoteSigningConfig = mock(RemoteSigningConfig.class);
    Labels labels = mock(Labels.class);
    LoadTableResponse original =
        LoadTableResponse.builder()
            .withTableMetadata(metadata)
            .withRemoteSigningConfig(remoteSigningConfig)
            .withLabels(labels)
            .build();
    LoadTableResponse filtered = LoadTableResponse.builder().withTableMetadata(metadata).build();

    LoadTableResponse result =
        new ExperimentalIcebergReadRestrictionLoader()
            .preserveSnapshotFilteredFields(original, filtered);

    assertSame(metadata, result.tableMetadata());
    assertSame(remoteSigningConfig, result.remoteSigningConfig());
    assertSame(labels, result.labels());
  }

  @Test
  void testLoadWithoutPolicyDispatcherReturnsOriginalResponse() throws Exception {
    LoadTableResponse response = response(SCHEMA);

    IcebergReadRestrictionLoader.Result result =
        load(null, TableIdentifier.of("schema", "table"), response);

    assertSame(response, result.response());
    assertFalse(result.etagSeed().isPresent());
  }

  @Test
  void testLoadWithoutAuthorizationFailsBeforeResolvingPolicies() throws Exception {
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class);
    LoadTableResponse response = response(SCHEMA);

    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class,
            () ->
                load(
                    dispatcher,
                    null,
                    METALAKE,
                    "catalog",
                    TableIdentifier.of("schema", "table"),
                    response));

    assertEquals(
        "Iceberg read restrictions require authorization; set gravitino.authorization.enable=true",
        exception.getMessage());
    verifyNoInteractions(dispatcher);
  }

  @Test
  void testLoadWithoutApplicablePoliciesQueriesTableAndColumns() throws Exception {
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class, CALLS_REAL_METHODS);
    when(dispatcher.listPolicyInfosForMetadataObject(eq(METALAKE), any(MetadataObject.class)))
        .thenReturn(new PolicyEntity[0]);
    LoadTableResponse response = response(SCHEMA);

    IcebergReadRestrictionLoader.Result result =
        load(dispatcher, TableIdentifier.of("schema", "table"), response);

    assertSame(response, result.response());
    assertFalse(result.etagSeed().isPresent());
    ArgumentCaptor<MetadataObject> objects = ArgumentCaptor.forClass(MetadataObject.class);
    verify(dispatcher, times(4)).listPolicyInfosForMetadataObject(eq(METALAKE), objects.capture());
    // The dispatcher learns the loaded columns, so that it need not load the table again.
    verify(dispatcher, times(1))
        .listPolicyInfosForLoadedTable(
            METALAKE, objects.getAllValues().get(3), objects.getAllValues().subList(0, 3));
    // Columns come first so that a check of the objects loads the table once, not twice.
    for (int index = 0; index < 3; index++) {
      assertEquals(MetadataObject.Type.COLUMN, objects.getAllValues().get(index).type());
    }
    assertEquals(MetadataObject.Type.TABLE, objects.getAllValues().get(3).type());
  }

  @Test
  void testLoadBuildsRestrictedResponseAndSeed() throws Exception {
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class, CALLS_REAL_METHODS);
    when(dispatcher.listPolicyInfosForMetadataObject(eq(METALAKE), any(MetadataObject.class)))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(1);
              if (object.type() == MetadataObject.Type.TABLE) {
                return new PolicyEntity[] {
                  rowPolicy(1, "regional", "(region STRING) RETURNS BOOLEAN -> region = 'US'")
                };
              }
              if (object.type() == MetadataObject.Type.COLUMN && "region".equals(object.name())) {
                return new PolicyEntity[] {
                  maskPolicy(
                      2, "regional_mask", "(value STRING) RETURNS STRING -> show_last_4(value)")
                };
              }
              return new PolicyEntity[0];
            });
    RemoteSigningConfig remoteSigningConfig = mock(RemoteSigningConfig.class);
    Labels labels = mock(Labels.class);
    LoadTableResponse response =
        LoadTableResponse.builder()
            .withTableMetadata(response(SCHEMA).tableMetadata())
            .addAllConfig(Collections.singletonMap("test", "value"))
            .withRemoteSigningConfig(remoteSigningConfig)
            .withLabels(labels)
            .build();

    IcebergReadRestrictionLoader.Result result =
        load(dispatcher, TableIdentifier.of("schema", "table"), response);

    assertNotNull(result.response().readRestrictions().rowFilter());
    assertEquals(1, result.response().readRestrictions().columnProjections().size());
    assertEquals(2, result.response().readRestrictions().columnProjections().get(0).fieldId());
    assertTrue(result.etagSeed().isPresent());
    assertSame(response.tableMetadata(), result.response().tableMetadata());
    assertEquals(response.config(), result.response().config());
    assertSame(remoteSigningConfig, result.response().remoteSigningConfig());
    assertSame(labels, result.response().labels());
  }

  @Test
  void testEtagSeedIsThatOfTheCompleteLoad() throws Exception {
    AtomicReference<PolicyEntity[]> tablePolicies = new AtomicReference<>(new PolicyEntity[0]);
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class, CALLS_REAL_METHODS);
    when(dispatcher.listPolicyInfosForMetadataObject(eq(METALAKE), any(MetadataObject.class)))
        .thenAnswer(
            invocation ->
                invocation.<MetadataObject>getArgument(1).type() == MetadataObject.Type.TABLE
                    ? tablePolicies.get()
                    : new PolicyEntity[0]);
    AccessControlDispatcher accessControl = mock(AccessControlDispatcher.class);
    TableIdentifier table = TableIdentifier.of("schema", "table");
    assertEquals(Optional.empty(), etagSeed(dispatcher, accessControl));

    tablePolicies.set(
        new PolicyEntity[] {
          rowPolicy(1, "regional", "(region STRING) RETURNS BOOLEAN -> region = 'US'")
        });
    Optional<String> seed = etagSeed(dispatcher, accessControl);
    assertTrue(seed.isPresent());
    assertEquals(load(dispatcher, table, response(SCHEMA)).etagSeed(), seed);

    tablePolicies.set(
        new PolicyEntity[] {
          rowPolicy(1, "regional", "(region STRING) RETURNS BOOLEAN -> region = 'VN'")
        });
    assertNotEquals(seed, etagSeed(dispatcher, accessControl));

    // Whatever keeps a complete load from resolving the restrictions fails here in the same way.
    tablePolicies.set(
        new PolicyEntity[] {
          rowPolicy(1, "broken", "(missing STRING) RETURNS BOOLEAN -> missing = 'US'")
        });
    IllegalArgumentException loadFailure =
        assertThrows(
            IllegalArgumentException.class, () -> load(dispatcher, table, response(SCHEMA)));
    IllegalArgumentException seedFailure =
        assertThrows(IllegalArgumentException.class, () -> etagSeed(dispatcher, accessControl));
    assertEquals(loadFailure.getMessage(), seedFailure.getMessage());
    assertThrows(IllegalStateException.class, () -> etagSeed(dispatcher, null));
    assertEquals(Optional.empty(), etagSeed(null, null));
  }

  @Test
  void testEachDistinctExpressionIsParsedOnce() {
    PolicyDefinitions definitions = new PolicyDefinitions();
    PolicyEntity mask =
        maskPolicy(1, "mask", "(value STRING) RETURNS STRING -> show_last_4(value)");

    // Every column that inherits a mask gets a copy of the policy.
    assertSame(
        definitions.get(mask.copyWithInherited(true)),
        definitions.get(mask.copyWithInherited(true)));
    assertNotSame(
        definitions.get(mask),
        definitions.get(
            maskPolicy(2, "other", "(value STRING) RETURNS STRING -> show_first_4(value)")));
  }

  @Test
  void testLoadRejectsDottedTableNameWithPolicyDispatcher() throws Exception {
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class, CALLS_REAL_METHODS);

    IllegalNameIdentifierException exception =
        assertThrows(
            IllegalNameIdentifierException.class,
            () ->
                load(
                    dispatcher, TableIdentifier.of("schema", "table.with.dots"), response(SCHEMA)));

    assertTrue(exception.getMessage().contains("table.with.dots"));
  }

  @Test
  void testLoadRejectsDottedColumnNameWithPolicyDispatcher() throws Exception {
    Schema schema = new Schema(Types.NestedField.optional(1, "a.b", Types.StringType.get()));
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class, CALLS_REAL_METHODS);
    when(dispatcher.listPolicyInfosForMetadataObject(eq(METALAKE), any(MetadataObject.class)))
        .thenReturn(new PolicyEntity[0]);

    IllegalNameIdentifierException exception =
        assertThrows(
            IllegalNameIdentifierException.class,
            () -> load(dispatcher, TableIdentifier.of("schema", "table"), response(schema)));

    assertTrue(exception.getMessage().contains("a.b"));
  }

  @Test
  void testLoadRejectsDottedAncestorNamesWithPolicyDispatcher() throws Exception {
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class, CALLS_REAL_METHODS);
    TableIdentifier table = TableIdentifier.of("schema", "table");

    IllegalNameIdentifierException metalakeError =
        assertThrows(
            IllegalNameIdentifierException.class,
            () -> load(dispatcher, "metalake.with.dots", "catalog", table, response(SCHEMA)));
    IllegalNameIdentifierException catalogError =
        assertThrows(
            IllegalNameIdentifierException.class,
            () -> load(dispatcher, METALAKE, "catalog.with.dots", table, response(SCHEMA)));
    IllegalNameIdentifierException schemaError =
        assertThrows(
            IllegalNameIdentifierException.class,
            () ->
                load(
                    dispatcher,
                    METALAKE,
                    "catalog",
                    TableIdentifier.of("schema.with.dots", "table"),
                    response(SCHEMA)));

    assertTrue(metalakeError.getMessage().contains("metalake.with.dots"));
    assertTrue(catalogError.getMessage().contains("catalog.with.dots"));
    assertTrue(schemaError.getMessage().contains("schema.with.dots"));
  }

  @Test
  void testResolvesAndDeduplicatesCanonicalPolicies() {
    PolicyEntity[] rowPolicies =
        new PolicyEntity[] {
          rowPolicy(
              1,
              "first",
              "(region STRING, id INTEGER) RETURNS BOOLEAN -> region = 'US' AND id IN (2, 1)"),
          rowPolicy(
              2,
              "second",
              "(id INTEGER, region STRING) RETURNS BOOLEAN -> id IN (1, 2) AND region = 'US'")
        };
    Map<Integer, PolicyEntity[]> columnPolicies = new LinkedHashMap<>();
    columnPolicies.put(
        2,
        new PolicyEntity[] {
          maskPolicy(3, "mask_one", "(value STRING) RETURNS STRING -> show_last_4(value)"),
          maskPolicy(4, "mask_two", "(value STRING) RETURNS STRING -> show_last_4(value)")
        });

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            rowPolicies, columnPolicies, SCHEMA, context("alice"));

    assertNotNull(restrictions.rowFilter());
    assertEquals(1, restrictions.columnProjections().size());
    assertEquals("show-last-4", restrictions.columnProjections().get(0).name());
    assertEquals(2, restrictions.columnProjections().get(0).fieldId());
  }

  @Test
  void testRejectsTableMaskOnIncompatibleFieldTypes() {
    PolicyEntity mask =
        maskPolicy(1, "string_mask", "(value STRING) RETURNS STRING -> show_last_4(value)");
    Map<Integer, PolicyEntity[]> policiesByField = new LinkedHashMap<>();
    for (int fieldId = 1; fieldId <= 3; fieldId++) {
      policiesByField.put(fieldId, new PolicyEntity[] {mask});
    }

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                    new PolicyEntity[0], policiesByField, SCHEMA, context("alice")));
    assertEquals(
        "Cannot apply read restrictions to the requested table: Column-mask policy 'string_mask'"
            + " on column 'id' cannot be applied: Declared SQL type STRING does not match column"
            + " id, which is INTEGER",
        exception.getMessage());
  }

  @Test
  void testTypeMismatchNamesTheDeclaredAndTheColumnType() {
    Schema schema =
        new Schema(
            Types.NestedField.optional(1, "value", Types.LongType.get()),
            Types.NestedField.optional(2, "created_at", Types.TimestampType.withZone()),
            Types.NestedField.optional(3, "region", Types.StringType.get()));

    assertEquals(
        "Cannot apply read restrictions to the requested table: Column-mask policy 'mask_string'"
            + " on column 'value' cannot be applied: Declared SQL type STRING does not match"
            + " column value, which is LONG",
        maskLoadError(
            schema, 1, "mask_string", "(value STRING) RETURNS STRING -> show_last_4(value)"));
    assertEquals(
        "Cannot apply read restrictions to the requested table: Column-mask policy 'mask_ts'"
            + " on column 'created_at' cannot be applied: Declared SQL type TIMESTAMP does not"
            + " match column created_at, which is TIMESTAMP WITH TIME ZONE",
        maskLoadError(schema, 2, "mask_ts", "(value TIMESTAMP) RETURNS TIMESTAMP -> value"));

    PolicyEntity[] rowPolicies =
        new PolicyEntity[] {rowPolicy(1, "rf_long", "(region LONG) RETURNS BOOLEAN -> region = 1")};
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                    rowPolicies, Collections.emptyMap(), schema, context("alice")));
    assertEquals(
        "Cannot apply read restrictions to the requested table: Row-filter policy 'rf_long'"
            + " cannot be applied: Declared SQL type LONG does not match column region, which is"
            + " STRING",
        exception.getMessage());
  }

  @Test
  void testDeclarationNameUsesPolicyKeywords() {
    assertEquals("LONG", SqlRestrictionLiterals.declarationName(Types.LongType.get()));
    assertEquals(
        "DECIMAL(10,2)", SqlRestrictionLiterals.declarationName(Types.DecimalType.of(10, 2)));
    assertEquals(
        "TIMESTAMP", SqlRestrictionLiterals.declarationName(Types.TimestampType.withoutZone()));
    assertEquals(
        "TIMESTAMP WITH TIME ZONE",
        SqlRestrictionLiterals.declarationName(Types.TimestampType.withZone()));
    // A type no policy can declare keeps its Iceberg name.
    assertEquals("uuid", SqlRestrictionLiterals.declarationName(Types.UUIDType.get()));
  }

  private static String maskLoadError(Schema schema, int fieldId, String name, String expression) {
    Map<Integer, PolicyEntity[]> policiesByField =
        Collections.singletonMap(fieldId, new PolicyEntity[] {maskPolicy(1, name, expression)});
    return assertThrows(
            IllegalArgumentException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                    new PolicyEntity[0], policiesByField, schema, context("alice")))
        .getMessage();
  }

  @Test
  void testRejectsReplaceWithNullOnRequiredField() {
    PolicyEntity mask =
        maskPolicy(1, "null_mask", "(value INTEGER) RETURNS INTEGER -> replace_with_null(value)");
    Map<Integer, PolicyEntity[]> policiesByField = new LinkedHashMap<>();
    policiesByField.put(1, new PolicyEntity[] {mask});
    policiesByField.put(2, new PolicyEntity[] {mask});

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ExperimentalIcebergReadRestrictionLoader.resolve(
                new PolicyEntity[0], policiesByField, SCHEMA, context("alice")));
  }

  @Test
  void testRejectsNullableMaskResultForRequiredColumn() {
    PolicyEntity mask =
        maskPolicy(
            1,
            "conditional_mask",
            "(value INTEGER) RETURNS INTEGER -> CASE WHEN TRUE THEN mask_to_fixed_value(value) ELSE replace_with_null(value) END");
    Map<Integer, PolicyEntity[]> policiesByField = new LinkedHashMap<>();
    policiesByField.put(1, new PolicyEntity[] {mask});

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ExperimentalIcebergReadRestrictionLoader.resolve(
                new PolicyEntity[0], policiesByField, SCHEMA, context("alice")));
  }

  @Test
  void testBindsSubjectForRowFilterAndMask() {
    PolicyEntity[] rowPolicies =
        new PolicyEntity[] {
          rowPolicy(1, "owner", "(owner STRING) RETURNS BOOLEAN -> owner = CURRENT_USER()")
        };
    Map<Integer, PolicyEntity[]> columnPolicies = new LinkedHashMap<>();
    columnPolicies.put(
        2,
        new PolicyEntity[] {
          maskPolicy(
              2,
              "conditional_mask",
              "(value STRING) RETURNS STRING -> CASE WHEN is_group_member('auditors') THEN show_last_4(value) ELSE replace_with_null(value) END")
        });

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            rowPolicies,
            columnPolicies,
            SCHEMA,
            context("alice", Collections.singletonMap("auditors", false)));

    BoundLiteralPredicate<?> rowFilter = (BoundLiteralPredicate<?>) restrictions.rowFilter();
    assertEquals(3, rowFilter.ref().fieldId());
    assertEquals("alice", rowFilter.literal().value().toString());
    assertEquals("replace-with-null", restrictions.columnProjections().get(0).name());
  }

  @Test
  void testCombinesDistinctRowFiltersWithAnd() {
    PolicyEntity[] policies =
        new PolicyEntity[] {
          rowPolicy(1, "us", "(region STRING) RETURNS BOOLEAN -> region = 'US'"),
          rowPolicy(2, "mine", "(owner STRING) RETURNS BOOLEAN -> owner = CURRENT_USER()")
        };

    Expression filter =
        ExperimentalIcebergReadRestrictionLoader.resolve(
                policies, Collections.emptyMap(), SCHEMA, context("alice"))
            .rowFilter();

    assertInstanceOf(And.class, filter);
    assertTrue(retains(filter, row(1, "US", "alice")));
    assertFalse(retains(filter, row(2, "US", "bob")));
    assertFalse(retains(filter, row(3, "EU", "alice")));
    // The combined filter does not depend on the order the policies are listed in.
    PolicyEntity[] reversed = new PolicyEntity[] {policies[1], policies[0]};
    assertEquals(
        ExpressionParser.toJson(filter),
        ExpressionParser.toJson(
            ExperimentalIcebergReadRestrictionLoader.resolve(
                    reversed, Collections.emptyMap(), SCHEMA, context("alice"))
                .rowFilter()));
  }

  @Test
  void testContradictoryRowFiltersReadNoRowsInsteadOfFailing() {
    PolicyEntity[] policies =
        new PolicyEntity[] {
          rowPolicy(1, "north", "(region STRING) RETURNS BOOLEAN -> region = 'north'"),
          rowPolicy(2, "south", "(region STRING) RETURNS BOOLEAN -> region = 'south'")
        };

    Expression filter =
        ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                policies, Collections.emptyMap(), SCHEMA, context("alice"))
            .rowFilter();

    assertNotNull(filter);
    assertFalse(retains(filter, row(1, "north", "alice")));
    assertFalse(retains(filter, row(2, "south", "alice")));
    assertFalse(retains(filter, row(3, null, "alice")));
  }

  @Test
  void testAllRolesOfThePoliciesAreLookedUpTogether() throws Exception {
    AccessControlDispatcher dispatcher =
        roleDispatcher(rolesOf("alice", setOf("analyst")), setOf("analyst", "finance", "support"));
    PolicyEntity[] rowPolicies =
        new PolicyEntity[] {
          rowPolicy(1, "by_analyst", "() RETURNS BOOLEAN -> is_role_member('analyst')"),
          // 'dropped' does not exist, but its branch is not selected for alice.
          rowPolicy(
              2,
              "by_finance",
              "(region STRING) RETURNS BOOLEAN -> CASE WHEN is_role_member('analyst') THEN region ="
                  + " 'US' WHEN is_role_member('dropped') THEN TRUE ELSE"
                  + " NOT is_role_member('finance') END"),
          // Policies of another type on the table are not read as row filters.
          maskPolicy(3, "stray_mask", "(owner STRING) RETURNS STRING -> 'x'")
        };
    Map<Integer, PolicyEntity[]> maskPolicies =
        Collections.singletonMap(
            3,
            new PolicyEntity[] {
              maskPolicy(
                  4,
                  "mask_owner",
                  "(owner STRING) RETURNS STRING -> CASE WHEN is_role_member('support') THEN owner"
                      + " ELSE show_last_4(owner) END")
            });

    PrincipalUtils.doAs(
        new UserPrincipal("alice"),
        () -> {
          ReadRestrictions restrictions =
              ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                  rowPolicies,
                  maskPolicies,
                  SCHEMA,
                  new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                      "alice", METALAKE, dispatcher));
          assertTrue(retains(restrictions.rowFilter(), row(1, "US", "alice")));
          assertFalse(retains(restrictions.rowFilter(), row(2, "EU", "alice")));
          assertEquals(1, restrictions.columnProjections().size());
          return null;
        });

    verify(dispatcher, times(1))
        .checkDirectRoleMemberships(
            METALAKE, "alice", setOf("analyst", "dropped", "finance", "support"));
    verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testPoliciesWithoutRolesDoNotLookUpRoles() throws Exception {
    AccessControlDispatcher dispatcher = mock(AccessControlDispatcher.class);

    PrincipalUtils.doAs(
        new UserPrincipal("alice"),
        () -> {
          ReadRestrictions restrictions =
              ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                  new PolicyEntity[] {
                    rowPolicy(1, "us", "(region STRING) RETURNS BOOLEAN -> region = 'US'")
                  },
                  Collections.emptyMap(),
                  SCHEMA,
                  new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                      "alice", METALAKE, dispatcher));
          assertNotNull(restrictions.rowFilter());
          return null;
        });

    verifyNoInteractions(dispatcher);
  }

  @Test
  void testInvalidPolicyIsReportedInOrderWhenRolesAreLookedUp() throws Exception {
    AccessControlDispatcher dispatcher =
        roleDispatcher(rolesOf("alice", setOf()), setOf("analyst"));
    PolicyEntity broken =
        rowPolicy(2, "broken_policy", "(region STRING) RETURNS BOOLEAN -> region = = 'x'");
    PolicyEntity byRole =
        rowPolicy(1, "by_role", "() RETURNS BOOLEAN -> is_role_member('analyst')");
    PolicyEntity byDroppedRole =
        rowPolicy(3, "by_dropped_role", "() RETURNS BOOLEAN -> is_role_member('dropped')");

    PrincipalUtils.doAs(
        new UserPrincipal("alice"),
        () -> {
          // Looking up the roles parses every policy, but does not report the broken one itself.
          assertTrue(
              loadFailure(dispatcher, byDroppedRole, broken)
                  .contains("Row-filter policy 'by_dropped_role' cannot be applied"));
          assertTrue(
              loadFailure(dispatcher, byRole, broken, byDroppedRole)
                  .contains("Row-filter policy 'broken_policy' cannot be applied"));
          return null;
        });
  }

  @Test
  void testRegionFilterAndRoleFilterCombineForMembersAndNonMembers() {
    // Bug #38482: a row filter on the data and a row filter on the reader's role, on one table.
    PolicyEntity[] policies =
        new PolicyEntity[] {
          rowPolicy(1, "rf_pol_row", "(region STRING) RETURNS BOOLEAN -> region = 'north'"),
          rowPolicy(
              2, "rf_pol_role", "(region STRING) RETURNS BOOLEAN -> is_role_member('rf_test_role')")
        };

    Expression member =
        ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                policies,
                Collections.emptyMap(),
                SCHEMA,
                roleContext("alice", Collections.singletonMap("rf_test_role", true)))
            .rowFilter();
    assertTrue(retains(member, row(1, "north", "alice")));
    assertFalse(retains(member, row(2, "south", "alice")));
    assertEquals(
        ExpressionParser.toJson(
            ExperimentalIcebergReadRestrictionLoader.resolve(
                    new PolicyEntity[] {policies[0]},
                    Collections.emptyMap(),
                    SCHEMA,
                    context("alice"))
                .rowFilter()),
        ExpressionParser.toJson(member));

    Expression nonMember =
        ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                policies,
                Collections.emptyMap(),
                SCHEMA,
                roleContext("bob", Collections.singletonMap("rf_test_role", false)))
            .rowFilter();
    assertEquals(Expression.Operation.FALSE, nonMember.op());
  }

  @Test
  void testSameRowFilterInTwoPoliciesCountsOnce() {
    PolicyEntity[] policies =
        new PolicyEntity[] {
          rowPolicy(1, "north_a", "(region STRING) RETURNS BOOLEAN -> region = 'north'"),
          rowPolicy(2, "north_b", "(region STRING) RETURNS BOOLEAN -> region = 'north'")
        };

    Expression filter =
        ExperimentalIcebergReadRestrictionLoader.resolve(
                policies, Collections.emptyMap(), SCHEMA, context("alice"))
            .rowFilter();
    assertInstanceOf(BoundLiteralPredicate.class, filter);
  }

  @Test
  void testRowFilterThatCannotBeAppliedStillFailsAlongsideOthers() {
    PolicyEntity[] policies =
        new PolicyEntity[] {
          rowPolicy(1, "north", "(region STRING) RETURNS BOOLEAN -> region = 'north'"),
          rowPolicy(2, "wrong_type", "(region INTEGER) RETURNS BOOLEAN -> region = 1")
        };

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                    policies, Collections.emptyMap(), SCHEMA, context("alice")));
    assertTrue(
        exception
            .getMessage()
            .startsWith(
                "Cannot apply read restrictions to the requested table: Row-filter policy"
                    + " 'wrong_type' cannot be applied:"),
        exception.getMessage());
  }

  @Test
  void testIgnoresAllowAllAlongsideRowFilter() {
    PolicyEntity[] policies =
        new PolicyEntity[] {
          rowPolicy(1, "allow", "() RETURNS BOOLEAN -> TRUE"),
          rowPolicy(2, "us", "(region STRING) RETURNS BOOLEAN -> region = 'US'")
        };

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            policies, Collections.emptyMap(), SCHEMA, context("alice"));
    assertNotNull(restrictions.rowFilter());
  }

  @Test
  void testAllAllowAllRowFiltersAreUnrestricted() {
    PolicyEntity[] policies =
        new PolicyEntity[] {
          rowPolicy(1, "first", "() RETURNS BOOLEAN -> TRUE"),
          rowPolicy(2, "second", "() RETURNS BOOLEAN -> TRUE")
        };

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            policies, Collections.emptyMap(), SCHEMA, context("alice"));
    assertTrue(restrictions.isEmpty());
  }

  @Test
  void testLoadErrorNamesPolicyAndReasonWithoutLiteralValues() {
    PolicyEntity[] policies =
        new PolicyEntity[] {
          rowPolicy(
              1,
              "secret_policy",
              "(secret_column STRING) RETURNS BOOLEAN -> secret_column = 'secret_value'")
        };

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                    policies, Collections.emptyMap(), SCHEMA, context("alice")));
    assertEquals(
        "Cannot apply read restrictions to the requested table: Row-filter policy 'secret_policy'"
            + " cannot be applied: Cannot find top-level SQL parameter: SECRET_COLUMN",
        exception.getMessage());
    assertFalse(exception.getMessage().contains("secret_value"));
    assertNull(exception.getCause());
  }

  @Test
  void testLoadErrorDoesNotQuoteExpressionThatNoLongerParses() {
    PolicyEntity[] policies =
        new PolicyEntity[] {
          rowPolicy(
              1, "broken_policy", "(region STRING) RETURNS BOOLEAN -> region = = 'secret_value'")
        };

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                    policies, Collections.emptyMap(), SCHEMA, context("alice")));
    assertEquals(
        "Cannot apply read restrictions to the requested table: Row-filter policy 'broken_policy'"
            + " cannot be applied: its expression is not valid restricted-sql-v1",
        exception.getMessage());
    assertNull(exception.getCause());
  }

  @Test
  void testLoadErrorStaysGenericForServerFaults() {
    PolicyEntity[] policies =
        new PolicyEntity[] {rowPolicy(1, "us", "(region STRING) RETURNS BOOLEAN -> region = 'US'")};
    IcebergReadRestrictionConverter.BindingContext failing =
        new IcebergReadRestrictionConverter.BindingContext() {
          @Override
          public String sessionUser() {
            throw new IllegalStateException("store down");
          }

          @Override
          public Optional<Boolean> groupMembership(String group) {
            return Optional.empty();
          }
        };

    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                    policies, Collections.emptyMap(), SCHEMA, failing));
    assertEquals(
        "Unable to resolve read restrictions for the requested table", exception.getMessage());
    assertNull(exception.getCause());
  }

  @Test
  void testEmptyGroupsSelectNonMemberBranchIncludingUnrestrictedFallback() throws Exception {
    AccessControlDispatcher dispatcher = mock(AccessControlDispatcher.class);
    when(dispatcher.getGroup(METALAKE, "auditors")).thenReturn(mock(Group.class));

    PrincipalUtils.doAs(
        new UserPrincipal("alice"),
        () -> {
          IcebergReadRestrictionConverter.BindingContext bindingContext =
              new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                  "alice", METALAKE, dispatcher);
          ReadRestrictions unrestricted =
              ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                  new PolicyEntity[] {
                    rowPolicy(
                        1,
                        "restrict_members",
                        "() RETURNS BOOLEAN -> CASE WHEN is_group_member('auditors') THEN FALSE ELSE TRUE END")
                  },
                  Collections.emptyMap(),
                  SCHEMA,
                  bindingContext);
          assertTrue(unrestricted.isEmpty());

          ReadRestrictions restricted =
              ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                  new PolicyEntity[] {
                    rowPolicy(
                        2,
                        "restrict_non_members",
                        "(owner STRING) RETURNS BOOLEAN -> CASE WHEN is_group_member('auditors') THEN TRUE ELSE owner = CURRENT_USER() END")
                  },
                  Collections.emptyMap(),
                  SCHEMA,
                  bindingContext);
          assertNotNull(restricted.rowFilter());
          return null;
        });
  }

  @Test
  void testInconsistentIdentityDoesNotBecomeNonMembership() throws Exception {
    AccessControlDispatcher dispatcher = mock(AccessControlDispatcher.class);
    when(dispatcher.getGroup(METALAKE, "auditors")).thenReturn(mock(Group.class));

    Optional<Boolean> nonMember =
        PrincipalUtils.doAs(
            new UserPrincipal("alice"),
            () ->
                new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                        "alice", METALAKE, dispatcher)
                    .groupMembership("auditors"));
    Optional<Boolean> inconsistent =
        PrincipalUtils.doAs(
            new UserPrincipal("bob"),
            () ->
                new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                        "alice", METALAKE, dispatcher)
                    .groupMembership("auditors"));

    assertEquals(Optional.of(false), nonMember);
    assertFalse(inconsistent.isPresent());
  }

  @Test
  void testRoleMembershipUsesRolesGrantedDirectlyToTheUser() throws Exception {
    AccessControlDispatcher dispatcher =
        roleDispatcher(
            rolesOf("alice", setOf("analyst", "other")), setOf("analyst", "finance", "other"));

    PrincipalUtils.doAs(
        new UserPrincipal("alice"),
        () -> {
          IcebergReadRestrictionConverter.BindingContext bindingContext =
              new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                  "alice", METALAKE, dispatcher);
          assertEquals(Optional.of(true), bindingContext.roleMembership("analyst"));
          assertEquals(Optional.of(false), bindingContext.roleMembership("finance"));
          assertFalse(bindingContext.roleMembership("dropped").isPresent());
          assertEquals(Optional.of(true), bindingContext.roleMembership("analyst"));
          return null;
        });

    // Without an announcement each distinct role is looked up once.
    verify(dispatcher, times(3)).checkDirectRoleMemberships(eq(METALAKE), eq("alice"), any());
    // Neither the user nor the privileges of a role are loaded.
    verify(dispatcher, times(0)).getUser(any(), any());
    verify(dispatcher, times(0)).getRole(any(), any());
    // Roles are read from Gravitino, not from the groups of the authenticated principal.
    verify(dispatcher, times(0)).getGroup(any(), any());
  }

  @Test
  void testUnresolvedRoleLookupDoesNotBecomeNonMembership() throws Exception {
    AccessControlDispatcher unknownUser = roleDispatcher(Collections.emptyMap(), setOf("analyst"));

    AccessControlDispatcher failing = mock(AccessControlDispatcher.class);
    when(failing.checkDirectRoleMemberships(any(), any(), any()))
        .thenThrow(new IllegalStateException("store down"));

    PrincipalUtils.doAs(
        new UserPrincipal("alice"),
        () -> {
          assertFalse(
              new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                      "alice", METALAKE, unknownUser)
                  .roleMembership("analyst")
                  .isPresent());
          assertFalse(
              new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                      "alice", METALAKE, failing)
                  .roleMembership("analyst")
                  .isPresent());
          assertFalse(
              new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                      "alice", METALAKE, null)
                  .roleMembership("analyst")
                  .isPresent());
          return null;
        });
  }

  @Test
  void testRolePolicySelectsBranchAndUnknownRoleFailsLoad() throws Exception {
    AccessControlDispatcher dispatcher =
        roleDispatcher(rolesOf("alice", setOf("analyst"), "bob", setOf()), setOf("analyst"));

    String filter =
        "(owner STRING) RETURNS BOOLEAN -> CASE WHEN is_role_member('analyst') THEN TRUE ELSE owner = CURRENT_USER() END";
    String mask =
        "(value STRING) RETURNS STRING -> CASE WHEN is_role_member('analyst') THEN value ELSE show_last_4(value) END";

    PrincipalUtils.doAs(
        new UserPrincipal("alice"),
        () -> {
          ReadRestrictions member =
              ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                  new PolicyEntity[] {rowPolicy(1, "by_role", filter)},
                  Collections.singletonMap(
                      2, new PolicyEntity[] {maskPolicy(2, "mask_by_role", mask)}),
                  SCHEMA,
                  new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                      "alice", METALAKE, dispatcher));
          assertTrue(member.isEmpty());
          return null;
        });

    PrincipalUtils.doAs(
        new UserPrincipal("bob"),
        () -> {
          ReadRestrictions nonMember =
              ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                  new PolicyEntity[] {rowPolicy(1, "by_role", filter)},
                  Collections.singletonMap(
                      2, new PolicyEntity[] {maskPolicy(2, "mask_by_role", mask)}),
                  SCHEMA,
                  new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                      "bob", METALAKE, dispatcher));
          assertNotNull(nonMember.rowFilter());
          assertFalse(nonMember.isEmpty());

          IllegalArgumentException exception =
              assertThrows(
                  IllegalArgumentException.class,
                  () ->
                      ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                          new PolicyEntity[] {
                            rowPolicy(
                                3,
                                "by_dropped_role",
                                "() RETURNS BOOLEAN -> is_role_member('dropped')")
                          },
                          Collections.emptyMap(),
                          SCHEMA,
                          new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                              "bob", METALAKE, dispatcher)));
          assertEquals(
              "Cannot apply read restrictions to the requested table: Row-filter policy"
                  + " 'by_dropped_role' cannot be applied: Cannot resolve role membership for"
                  + " read restriction",
              exception.getMessage());
          return null;
        });
  }

  @Test
  void testIgnoresIdentityMasksAlongsideEffectiveMasks() {
    PolicyEntity identity = maskPolicy(1, "identity", "(value STRING) RETURNS STRING -> value");
    PolicyEntity mask =
        maskPolicy(2, "masked", "(value STRING) RETURNS STRING -> show_last_4(value)");
    Map<Integer, PolicyEntity[]> policies = new LinkedHashMap<>();
    policies.put(2, new PolicyEntity[] {identity, mask});
    policies.put(3, new PolicyEntity[] {mask, identity});

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            new PolicyEntity[0], policies, SCHEMA, context("alice"));

    assertEquals(2, restrictions.columnProjections().size());
    assertEquals(2, restrictions.columnProjections().get(0).fieldId());
    assertEquals(3, restrictions.columnProjections().get(1).fieldId());
    assertEquals("show-last-4", restrictions.columnProjections().get(0).name());
    assertEquals("show-last-4", restrictions.columnProjections().get(1).name());
  }

  @Test
  void testConditionalIdentityMaskDoesNotConflictWithEffectiveMask() {
    Map<Integer, PolicyEntity[]> policies =
        Collections.singletonMap(
            2,
            new PolicyEntity[] {
              maskPolicy(
                  1,
                  "conditional",
                  "(value STRING) RETURNS STRING -> CASE WHEN is_group_member('auditors') THEN show_first_4(value) ELSE value END"),
              maskPolicy(2, "masked", "(value STRING) RETURNS STRING -> show_last_4(value)")
            });

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            new PolicyEntity[0],
            policies,
            SCHEMA,
            context("alice", Collections.singletonMap("auditors", false)));

    assertEquals(1, restrictions.columnProjections().size());
    assertEquals(2, restrictions.columnProjections().get(0).fieldId());
    assertEquals("show-last-4", restrictions.columnProjections().get(0).name());
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolve(
                    new PolicyEntity[0],
                    policies,
                    SCHEMA,
                    context("alice", Collections.singletonMap("auditors", true))));
    assertTrue(exception.getMessage().contains("Conflicting column-mask"));
  }

  @Test
  void testAllIdentityMasksAreUnrestricted() {
    Map<Integer, PolicyEntity[]> policies =
        Collections.singletonMap(
            2,
            new PolicyEntity[] {
              maskPolicy(1, "identity", "(value STRING) RETURNS STRING -> value"),
              maskPolicy(
                  2,
                  "conditional",
                  "(value STRING) RETURNS STRING -> CASE WHEN is_group_member('auditors') THEN show_last_4(value) ELSE value END")
            });

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            new PolicyEntity[0],
            policies,
            SCHEMA,
            context("alice", Collections.singletonMap("auditors", false)));

    assertTrue(restrictions.isEmpty());
  }

  @Test
  void testRejectsIdentityMaskWithIncompatibleFieldType() {
    Map<Integer, PolicyEntity[]> policies =
        Collections.singletonMap(
            1,
            new PolicyEntity[] {
              maskPolicy(1, "identity", "(value STRING) RETURNS STRING -> value")
            });

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ExperimentalIcebergReadRestrictionLoader.resolve(
                new PolicyEntity[0], policies, SCHEMA, context("alice")));
  }

  @Test
  void testRejectsDistinctMasksForOneField() {
    Map<Integer, PolicyEntity[]> policies = new LinkedHashMap<>();
    policies.put(
        2,
        new PolicyEntity[] {
          maskPolicy(1, "first", "(value STRING) RETURNS STRING -> show_first_4(value)"),
          maskPolicy(2, "last", "(value STRING) RETURNS STRING -> show_last_4(value)")
        });

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolve(
                    new PolicyEntity[0], policies, SCHEMA, context("alice")));
    assertEquals(
        "Conflicting column-mask policies apply to column 'region': 'first', 'last'; only one distinct effective column-mask is supported per column",
        exception.getMessage());
  }

  @Test
  void testOmitsConstantTrueRowFilter() {
    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            new PolicyEntity[] {rowPolicy(1, "allow", "() RETURNS BOOLEAN -> TRUE")},
            Collections.emptyMap(),
            SCHEMA,
            context("alice"));

    assertTrue(restrictions.isEmpty());
  }

  private static StructLike row(int id, String region, String owner) {
    Object[] values = new Object[] {id, region, owner};
    return new StructLike() {
      @Override
      public int size() {
        return values.length;
      }

      @Override
      public <T> T get(int pos, Class<T> type) {
        return type.cast(values[pos]);
      }

      @Override
      public <T> void set(int pos, T value) {
        throw new UnsupportedOperationException();
      }
    };
  }

  private static boolean retains(Expression filter, StructLike row) {
    return ExpressionVisitors.visit(
        filter,
        new ExpressionVisitors.ExpressionVisitor<Boolean>() {
          @Override
          public Boolean alwaysTrue() {
            return true;
          }

          @Override
          public Boolean alwaysFalse() {
            return false;
          }

          @Override
          public Boolean and(Boolean a, Boolean b) {
            return a && b;
          }

          @Override
          public Boolean or(Boolean a, Boolean b) {
            return a || b;
          }

          @Override
          public Boolean not(Boolean a) {
            return !a;
          }

          @Override
          public <T> Boolean predicate(BoundPredicate<T> predicate) {
            return predicate.test(row);
          }
        });
  }

  private static IcebergReadRestrictionConverter.BindingContext roleContext(
      String user, Map<String, Boolean> roles) {
    return new IcebergReadRestrictionConverter.BindingContext() {
      @Override
      public String sessionUser() {
        return user;
      }

      @Override
      public Optional<Boolean> groupMembership(String group) {
        return Optional.empty();
      }

      @Override
      public Optional<Boolean> roleMembership(String role) {
        return Optional.ofNullable(roles.get(role));
      }
    };
  }

  private static Set<String> setOf(String... names) {
    return new HashSet<>(Arrays.asList(names));
  }

  private static Map<String, Set<String>> rolesOf(String user, Set<String> roles) {
    return Collections.singletonMap(user, roles);
  }

  private static Map<String, Set<String>> rolesOf(
      String user, Set<String> roles, String otherUser, Set<String> otherRoles) {
    Map<String, Set<String>> result = new LinkedHashMap<>(rolesOf(user, roles));
    result.put(otherUser, otherRoles);
    return result;
  }

  /** Answers role checks from the roles granted to each known user and the roles that exist. */
  private static AccessControlDispatcher roleDispatcher(
      Map<String, Set<String>> rolesByUser, Set<String> existingRoles) {
    AccessControlDispatcher dispatcher = mock(AccessControlDispatcher.class);
    when(dispatcher.checkDirectRoleMemberships(eq(METALAKE), any(), any()))
        .thenAnswer(
            invocation -> {
              Set<String> granted = rolesByUser.get(invocation.<String>getArgument(1));
              Set<String> asked = invocation.getArgument(2);
              return granted == null
                  ? Collections.emptyMap()
                  : asked.stream()
                      .filter(existingRoles::contains)
                      .collect(Collectors.toMap(role -> role, granted::contains));
            });
    return dispatcher;
  }

  private static String loadFailure(
      AccessControlDispatcher dispatcher, PolicyEntity... rowPolicies) {
    return assertThrows(
            IllegalArgumentException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                    rowPolicies,
                    Collections.emptyMap(),
                    SCHEMA,
                    new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                        "alice", METALAKE, dispatcher)))
        .getMessage();
  }

  private static PolicyEntity rowPolicy(long id, String name, String expression) {
    return policy(id, name, Policy.BuiltInType.ROW_FILTER, PolicyContents.rowFilter(expression));
  }

  private static LoadTableResponse response(Schema schema) {
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            schema, PartitionSpec.unpartitioned(), "s3://bucket/table", Collections.emptyMap());
    return LoadTableResponse.builder().withTableMetadata(metadata).build();
  }

  private static IcebergReadRestrictionLoader.Result load(
      PolicyDispatcher dispatcher, TableIdentifier table, LoadTableResponse response)
      throws Exception {
    return load(dispatcher, METALAKE, "catalog", table, response);
  }

  private static IcebergReadRestrictionLoader.Result load(
      PolicyDispatcher dispatcher,
      String metalake,
      String catalog,
      TableIdentifier table,
      LoadTableResponse response)
      throws Exception {
    return load(
        dispatcher, mock(AccessControlDispatcher.class), metalake, catalog, table, response);
  }

  private static IcebergReadRestrictionLoader.Result load(
      PolicyDispatcher dispatcher,
      AccessControlDispatcher accessControlDispatcher,
      String metalake,
      String catalog,
      TableIdentifier table,
      LoadTableResponse response)
      throws Exception {
    return withLoader(
        dispatcher,
        accessControlDispatcher,
        metalake,
        catalog,
        (loader, request) -> loader.load(request, table, response));
  }

  private static Optional<String> etagSeed(
      PolicyDispatcher dispatcher, AccessControlDispatcher accessControlDispatcher)
      throws Exception {
    return withLoader(
        dispatcher,
        accessControlDispatcher,
        METALAKE,
        "catalog",
        (loader, request) ->
            loader.etagSeed(request, TableIdentifier.of("schema", "table"), SCHEMA));
  }

  private static <T> T withLoader(
      PolicyDispatcher dispatcher,
      AccessControlDispatcher accessControlDispatcher,
      String metalake,
      String catalog,
      BiFunction<IcebergReadRestrictionLoader, IcebergRequestContext, T> operation)
      throws Exception {
    GravitinoEnv environment = GravitinoEnv.getInstance();
    PolicyDispatcher originalDispatcher = environment.internalPolicyDispatcher();
    AccessControlDispatcher originalAccessControl = environment.internalAccessControlDispatcher();
    Class<?> contextHolder =
        Class.forName(IcebergRESTServerContext.class.getName() + "$InstanceHolder");
    Object originalContext = FieldUtils.readStaticField(contextHolder, "INSTANCE", true);
    try {
      FieldUtils.writeField(environment, "internalPolicyDispatcher", dispatcher, true);
      FieldUtils.writeField(
          environment, "internalAccessControlDispatcher", accessControlDispatcher, true);
      IcebergConfigProvider configProvider = mock(IcebergConfigProvider.class);
      when(configProvider.getMetalakeName()).thenReturn(metalake);
      IcebergRESTServerContext.create(configProvider, false, true, false, null);
      IcebergRequestContext request = mock(IcebergRequestContext.class);
      when(request.catalogName()).thenReturn(catalog);
      when(request.metalakeName()).thenReturn(metalake);
      when(request.simpleCatalogName()).thenReturn(catalog);
      when(request.userName()).thenReturn("alice");
      return operation.apply(new ExperimentalIcebergReadRestrictionLoader(), request);
    } finally {
      FieldUtils.writeField(environment, "internalPolicyDispatcher", originalDispatcher, true);
      FieldUtils.writeField(
          environment, "internalAccessControlDispatcher", originalAccessControl, true);
      FieldUtils.writeStaticField(contextHolder, "INSTANCE", originalContext, true);
    }
  }

  private static PolicyEntity maskPolicy(long id, String name, String expression) {
    return policy(id, name, Policy.BuiltInType.COLUMN_MASK, PolicyContents.columnMask(expression));
  }

  private static PolicyEntity policy(
      long id, String name, Policy.BuiltInType type, PolicyContent content) {
    return PolicyEntity.builder()
        .withId(id)
        .withName(name)
        .withNamespace(NamespaceUtil.ofPolicy(METALAKE))
        .withPolicyType(type)
        .withComment("")
        .withEnabled(true)
        .withContent(content)
        .withAuditInfo(AuditInfo.EMPTY)
        .build();
  }

  private static IcebergReadRestrictionConverter.BindingContext context(String user) {
    return context(user, Collections.emptyMap());
  }

  private static IcebergReadRestrictionConverter.BindingContext context(
      String user, Map<String, Boolean> memberships) {
    return new IcebergReadRestrictionConverter.BindingContext() {
      @Override
      public String sessionUser() {
        return user;
      }

      @Override
      public Optional<Boolean> groupMembership(String group) {
        return Optional.ofNullable(memberships.get(group));
      }
    };
  }
}
