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
package org.apache.gravitino.storage.relational.po.auth;

import javax.annotation.Nullable;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/** An existing role, and whether it is granted directly to the user it was looked up for. */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class DirectRoleGrant {
  private String roleName;

  /** The ID of the user, or null if the user does not exist in the metalake of the role. */
  @Nullable private Long userId;

  /** The ID of the role if it is granted directly to the user, otherwise null. */
  @Nullable private Long grantedRoleId;
}
