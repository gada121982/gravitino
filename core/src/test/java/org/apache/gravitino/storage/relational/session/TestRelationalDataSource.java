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
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import org.apache.commons.dbcp2.DelegatingConnection;
import org.junit.jupiter.api.Test;

/** Checks what {@link RelationalDataSource} sends to the database when it lends a connection. */
public class TestRelationalDataSource {

  private static final Duration LONG_WINDOW = Duration.ofHours(1);

  @Test
  public void testRecentlyUsedConnectionIsNotValidated() throws SQLException {
    try (RelationalDataSource dataSource = createDataSource(LONG_WINDOW, h2Driver())) {
      Connection physical = borrowAndReturn(dataSource);

      assertSame(physical, borrowAndReturn(dataSource));
      verify(physical, never()).isValid(anyInt());
    }
  }

  @Test
  public void testIdleConnectionIsValidated() throws SQLException {
    // Without a window, every connection counts as idle for too long.
    try (RelationalDataSource dataSource = createDataSource(Duration.ZERO, h2Driver())) {
      Connection physical = borrowAndReturn(dataSource);
      assertSame(physical, borrowAndReturn(dataSource));
      verify(physical, times(2)).isValid(anyInt());

      doReturn(false).when(physical).isValid(anyInt());
      assertNotSame(physical, borrowAndReturn(dataSource));
      assertTrue(physical.isClosed());
    }
  }

  @Test
  public void testRecentlyUsedConnectionThatTheDriverClosedIsReplaced() throws SQLException {
    try (RelationalDataSource dataSource = createDataSource(LONG_WINDOW, h2Driver())) {
      Connection physical = borrowAndReturn(dataSource);
      physical.close();

      assertNotSame(physical, borrowAndReturn(dataSource));
    }
  }

  @Test
  public void testIsolationIsSetOnlyWhenConnectionIsOpened() throws SQLException {
    try (RelationalDataSource dataSource = createDataSource(LONG_WINDOW, h2Driver())) {
      Connection physical = borrowAndReturn(dataSource);
      assertSame(physical, borrowAndReturn(dataSource));

      assertEquals(Connection.TRANSACTION_READ_COMMITTED, physical.getTransactionIsolation());
      verify(physical, times(1)).setTransactionIsolation(anyInt());
    }
  }

  @Test
  public void testConnectionIsClosedWhenItsIsolationCannotBeSet() throws SQLException {
    Connection broken = mock(Connection.class);
    doThrow(new SQLException("no isolation")).when(broken).setTransactionIsolation(anyInt());
    Driver driver = mock(Driver.class);
    when(driver.connect(any(), any())).thenReturn(broken);

    try (RelationalDataSource dataSource = createDataSource(LONG_WINDOW, driver)) {
      assertThrows(SQLException.class, dataSource::getConnection);
      verify(broken, atLeastOnce()).close();
    }
  }

  private static RelationalDataSource createDataSource(Duration window, Driver driver) {
    RelationalDataSource dataSource = new RelationalDataSource(window);
    dataSource.setDriver(driver);
    dataSource.setUrl("jdbc:test");
    dataSource.setTestOnBorrow(true);
    dataSource.setDefaultAutoCommit(false);
    dataSource.setAccessToUnderlyingConnectionAllowed(true);
    return dataSource;
  }

  /** A driver whose connections record their calls and start at another isolation level. */
  private static Driver h2Driver() throws SQLException {
    Driver driver = mock(Driver.class);
    when(driver.connect(any(), any()))
        .thenAnswer(
            invocation -> {
              Connection h2 = DriverManager.getConnection("jdbc:h2:mem:relational_data_source");
              h2.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
              return mock(Connection.class, delegatesTo(h2));
            });
    return driver;
  }

  /** Lends one connection and returns the driver's connection behind it. */
  private static Connection borrowAndReturn(RelationalDataSource dataSource) throws SQLException {
    try (Connection connection = dataSource.getConnection()) {
      return ((DelegatingConnection<?>) connection).getInnermostDelegate();
    }
  }
}
