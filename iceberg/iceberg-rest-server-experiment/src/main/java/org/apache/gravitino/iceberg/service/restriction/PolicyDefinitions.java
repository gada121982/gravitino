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

import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.ColumnMaskContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.RowFilterContent;
import org.apache.gravitino.policy.sql.FunctionCall;
import org.apache.gravitino.policy.sql.Literal;
import org.apache.gravitino.policy.sql.RestrictedSqlExpressionParserFacade;
import org.apache.gravitino.policy.sql.SqlDefinition;
import org.apache.gravitino.policy.sql.SqlExpression;
import org.apache.gravitino.policy.sql.SqlFunction;

/**
 * Parses the policies of one table load, each distinct expression at most once. A mask that many
 * columns inherit is one policy with a copy for every column. Not thread-safe.
 */
final class PolicyDefinitions {
  private final Map<String, SqlDefinition> rowFilters = new HashMap<>();
  private final Map<String, SqlDefinition> columnMasks = new HashMap<>();

  /**
   * Returns the parsed expression of a row-filter or column-mask policy.
   *
   * @throws IllegalArgumentException if the stored expression is not valid
   */
  SqlDefinition get(PolicyEntity policy) {
    return policy.policyType() == Policy.BuiltInType.ROW_FILTER
        ? rowFilters.computeIfAbsent(
            ((RowFilterContent) policy.content()).expression(),
            RestrictedSqlExpressionParserFacade::parseRowFilter)
        : columnMasks.computeIfAbsent(
            ((ColumnMaskContent) policy.content()).expression(),
            RestrictedSqlExpressionParserFacade::parseColumnMask);
  }

  /**
   * Returns every role that the row filters of a table and the masks of its columns name, whether
   * or not the branch that names it is evaluated. A policy whose expression is not valid is
   * skipped: it fails the load when it is applied.
   */
  Set<String> roleNames(PolicyEntity[] tablePolicies, Collection<PolicyEntity[]> columnPolicies) {
    Set<String> roles = new LinkedHashSet<>();
    addRoleNames(tablePolicies, Policy.BuiltInType.ROW_FILTER, roles);
    columnPolicies.forEach(
        policies -> addRoleNames(policies, Policy.BuiltInType.COLUMN_MASK, roles));
    return roles;
  }

  private void addRoleNames(PolicyEntity[] policies, Policy.BuiltInType type, Set<String> roles) {
    Arrays.stream(policies)
        .filter(policy -> policy.policyType() == type)
        .forEach(
            policy -> {
              SqlDefinition definition;
              try {
                definition = get(policy);
              } catch (IllegalArgumentException exception) {
                return;
              }
              addRoleNames(definition.body(), roles);
            });
  }

  private static void addRoleNames(SqlExpression expression, Set<String> roles) {
    if (expression instanceof FunctionCall
        && ((FunctionCall) expression).function() == SqlFunction.IS_ROLE_MEMBER) {
      roles.add(((Literal) expression.children().get(0)).value());
      return;
    }
    expression.children().forEach(child -> addRoleNames(child, roles));
  }
}
