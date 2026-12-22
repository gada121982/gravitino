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
package org.apache.gravitino.storage.relational.session;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Connection;
import java.sql.SQLException;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.junit.jupiter.api.TestTemplate;

/** Checks the isolation level of store sessions on every supported database. */
public class TestSqlSessionIsolation extends TestJDBCBackend {

  @TestTemplate
  public void testStoreSessionsReadCommittedData() throws SQLException {
    // MySQL's own default is REPEATABLE READ, so there the level can only come from the pool.
    for (int i = 0; i < 3; i++) {
      Connection connection = SqlSessions.getSqlSession().getConnection();
      try {
        assertEquals(Connection.TRANSACTION_READ_COMMITTED, connection.getTransactionIsolation());
      } finally {
        SqlSessions.closeSqlSession();
      }
    }
  }
}
