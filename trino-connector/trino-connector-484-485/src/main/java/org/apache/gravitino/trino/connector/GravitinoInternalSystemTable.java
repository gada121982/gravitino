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
package org.apache.gravitino.trino.connector;

import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.connector.RecordCursor;
import io.trino.spi.connector.SystemTable;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.TupleDomain;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

/**
 * A system table of the internal connector, such as Iceberg's {@code $files}.
 *
 * <p>Trino reads a connector's system tables through its own system connector, which sends their
 * splits and table credentials to the workers as the table returns them. The internal connector's
 * classes come from a class loader Gravitino creates, which Trino's handle resolver does not know,
 * so a system table with its own split source failed on the workers with "Unknown handle id:
 * gravitino-iceberg:...". Its splits and credentials are wrapped here under Gravitino-registered
 * types, as for a table scan, and {@link GravitinoDataSourceProvider} unwraps them. The table and
 * column handles are the system connector's own and are not wrapped.
 */
public class GravitinoInternalSystemTable implements SystemTable {

  private final SystemTable internalTable;

  /**
   * Constructs a new GravitinoInternalSystemTable.
   *
   * @param internalTable the system table of the internal connector
   */
  public GravitinoInternalSystemTable(SystemTable internalTable) {
    this.internalTable = internalTable;
  }

  @Override
  public Distribution getDistribution() {
    return internalTable.getDistribution();
  }

  @Override
  public ConnectorTableMetadata getTableMetadata() {
    return internalTable.getTableMetadata();
  }

  @Override
  public RecordCursor cursor(
      ConnectorTransactionHandle transactionHandle,
      ConnectorSession session,
      TupleDomain<Integer> constraint) {
    return internalTable.cursor(transactionHandle, session, constraint);
  }

  @Override
  public RecordCursor cursor(
      ConnectorTransactionHandle transactionHandle,
      ConnectorSession session,
      TupleDomain<Integer> constraint,
      Set<Integer> requiredColumns,
      ConnectorSplit split) {
    return internalTable.cursor(transactionHandle, session, constraint, requiredColumns, split);
  }

  @Override
  public RecordCursor cursor(
      ConnectorTransactionHandle transactionHandle,
      ConnectorSession session,
      TupleDomain<Integer> constraint,
      Set<Integer> requiredColumns,
      ConnectorSplit split,
      ConnectorAccessControl accessControl) {
    return internalTable.cursor(
        transactionHandle, session, constraint, requiredColumns, split, accessControl);
  }

  @Override
  public ConnectorPageSource pageSource(
      ConnectorTransactionHandle transactionHandle,
      ConnectorSession session,
      TupleDomain<Integer> constraint) {
    return internalTable.pageSource(transactionHandle, session, constraint);
  }

  @Override
  public ConnectorPageSource pageSource(
      ConnectorTransactionHandle transactionHandle,
      ConnectorSession session,
      TupleDomain<Integer> constraint,
      ConnectorAccessControl accessControl) {
    return internalTable.pageSource(transactionHandle, session, constraint, accessControl);
  }

  @Override
  public Optional<ConnectorSplitSource> splitSource(
      ConnectorSession connectorSession, TupleDomain<ColumnHandle> constraint) {
    return internalTable
        .splitSource(connectorSession, constraint)
        .map(SystemTableSplitSource::new);
  }

  @Override
  public Optional<ConnectorTableCredentials> getTableCredentials(ConnectorSession session) {
    return internalTable.getTableCredentials(session).map(GravitinoTableCredentials::new);
  }

  /**
   * Wraps each split of the internal system table. Unlike a table scan's split source, the dynamic
   * filter is passed on as it is: its columns are the system connector's own handles.
   */
  static class SystemTableSplitSource implements ConnectorSplitSource {

    private final ConnectorSplitSource internalSource;

    SystemTableSplitSource(ConnectorSplitSource internalSource) {
      this.internalSource = internalSource;
    }

    @Override
    public CompletableFuture<List<ConnectorSplit>> getNextBatch(
        int maxSize, DynamicFilterSnapshot dynamicFilterSnapshot) {
      return internalSource
          .getNextBatch(maxSize, dynamicFilterSnapshot)
          .thenApply(
              splits ->
                  splits.stream()
                      .map(
                          split ->
                              (ConnectorSplit)
                                  new GravitinoSplitManager482.GravitinoSplit482(split))
                      .collect(Collectors.toList()));
    }

    @Override
    public void close() {
      internalSource.close();
    }

    @Override
    public boolean isFinished() {
      return internalSource.isFinished();
    }

    @Override
    public Optional<List<Object>> getTableExecuteSplitsInfo() {
      return internalSource.getTableExecuteSplitsInfo();
    }

    @Override
    public long getRequestedDynamicFilterWaitTimeoutMillis() {
      return internalSource.getRequestedDynamicFilterWaitTimeoutMillis();
    }

    @Override
    public Metrics getMetrics() {
      return internalSource.getMetrics();
    }
  }
}
