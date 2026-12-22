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

import com.google.common.annotations.VisibleForTesting;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.commons.dbcp2.ConnectionFactory;
import org.apache.commons.dbcp2.PoolableConnection;
import org.apache.commons.dbcp2.PoolableConnectionFactory;
import org.apache.commons.pool2.DestroyMode;
import org.apache.commons.pool2.ObjectPool;
import org.apache.commons.pool2.PooledObject;

/**
 * The pooled data source of the relational entity store.
 *
 * <p>Most store reads borrow a connection for a single statement, so each extra statement sent
 * while borrowing costs as much as the read itself. This data source leaves out two of them:
 *
 * <ul>
 *   <li>A connection that was returned to the pool less than {@link #VALIDATION_BYPASS_WINDOW} ago
 *       is lent again without asking the database whether it is alive. If it died in between, the
 *       statement that uses it fails and the pool drops the connection.
 *   <li>The isolation level is set once, when a connection to the database is opened, and not for
 *       every session. Code that uses a pooled connection must not change its isolation level.
 * </ul>
 */
final class RelationalDataSource extends BasicDataSource {

  @VisibleForTesting static final Duration VALIDATION_BYPASS_WINDOW = Duration.ofSeconds(1);

  private final Duration validationBypassWindow;

  RelationalDataSource() {
    this(VALIDATION_BYPASS_WINDOW);
  }

  @VisibleForTesting
  RelationalDataSource(Duration validationBypassWindow) {
    this.validationBypassWindow = validationBypassWindow;
  }

  @Override
  protected ConnectionFactory createConnectionFactory() throws SQLException {
    ConnectionFactory delegate = super.createConnectionFactory();
    return () -> {
      Connection connection = delegate.createConnection();
      try {
        connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
        return connection;
      } catch (SQLException | RuntimeException e) {
        // The pool does not know this connection yet, so nothing else would close it.
        try {
          connection.close();
        } catch (SQLException closeFailure) {
          e.addSuppressed(closeFailure);
        }
        throw e;
      }
    };
  }

  @Override
  protected PoolableConnectionFactory createPoolableConnectionFactory(
      ConnectionFactory connectionFactory) throws SQLException {
    return new RecentUseAwareFactory(
        super.createPoolableConnectionFactory(connectionFactory), validationBypassWindow);
  }

  /**
   * The factory that DBCP configured, except that a recently used connection counts as valid.
   *
   * <p>DBCP only accepts a {@link PoolableConnectionFactory}, so this class extends it, but every
   * call goes to the configured factory and the state inherited here is not used.
   */
  private static final class RecentUseAwareFactory extends PoolableConnectionFactory {

    private final PoolableConnectionFactory delegate;
    private final Duration validationBypassWindow;

    private RecentUseAwareFactory(
        PoolableConnectionFactory delegate, Duration validationBypassWindow) {
      super(delegate.getConnectionFactory(), delegate.getDataSourceJmxObjectName());
      this.delegate = delegate;
      this.validationBypassWindow = validationBypassWindow;
    }

    @Override
    public boolean validateObject(PooledObject<PoolableConnection> pooled) {
      return usedRecently(pooled) || delegate.validateObject(pooled);
    }

    private boolean usedRecently(PooledObject<PoolableConnection> pooled) {
      if (pooled.getIdleDuration().compareTo(validationBypassWindow) >= 0) {
        return false;
      }
      try {
        // A driver marks its connection closed after an I/O error; reading that mark sends nothing.
        // PoolableConnection.isClosed() is not used because it also closes the pooled connection.
        return !pooled.getObject().getInnermostDelegate().isClosed();
      } catch (SQLException e) {
        return false;
      }
    }

    @Override
    public synchronized ObjectPool<PoolableConnection> getPool() {
      return delegate.getPool();
    }

    @Override
    public synchronized void setPool(ObjectPool<PoolableConnection> pool) {
      delegate.setPool(pool);
    }

    @Override
    public PooledObject<PoolableConnection> makeObject() throws SQLException {
      return delegate.makeObject();
    }

    @Override
    public void activateObject(PooledObject<PoolableConnection> pooled) throws SQLException {
      delegate.activateObject(pooled);
    }

    @Override
    public void passivateObject(PooledObject<PoolableConnection> pooled) throws SQLException {
      delegate.passivateObject(pooled);
    }

    @Override
    public void destroyObject(PooledObject<PoolableConnection> pooled) throws SQLException {
      delegate.destroyObject(pooled);
    }

    @Override
    public void destroyObject(PooledObject<PoolableConnection> pooled, DestroyMode mode)
        throws SQLException {
      delegate.destroyObject(pooled, mode);
    }
  }
}
