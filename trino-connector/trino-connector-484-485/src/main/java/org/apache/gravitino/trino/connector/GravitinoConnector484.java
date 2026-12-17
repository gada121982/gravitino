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

import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorNodePartitioningProvider;
import io.trino.spi.connector.ConnectorPageSourceProviderFactory;
import io.trino.spi.connector.ConnectorSplitManager;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorContext;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorMetadata;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorMetadataAdapter;

/**
 * The Trino 484-485 variant of the Gravitino connector. As the 482 one, with what Trino 485
 * changed: a page source provider is created with the memory context of its table scan.
 */
public class GravitinoConnector484 extends GravitinoConnector {

  /**
   * Constructs a new GravitinoConnector484.
   *
   * @param connectorContext the catalog connector context
   */
  public GravitinoConnector484(CatalogConnectorContext connectorContext) {
    super(connectorContext);
  }

  @Override
  protected GravitinoMetadata createGravitinoMetadata(
      CatalogConnectorMetadata catalogConnectorMetadata,
      CatalogConnectorMetadataAdapter metadataAdapter,
      ConnectorMetadata internalMetadata) {
    return new GravitinoMetadata484(catalogConnectorMetadata, metadataAdapter, internalMetadata);
  }

  @Override
  public ConnectorSplitManager getSplitManager() {
    ConnectorSplitManager splitManager =
        catalogConnectorContext.getInternalConnector().getSplitManager();
    return new GravitinoSplitManager482(splitManager);
  }

  @Override
  public ConnectorNodePartitioningProvider getNodePartitioningProvider() {
    ConnectorNodePartitioningProvider nodePartitioningProvider =
        catalogConnectorContext.getInternalConnector().getNodePartitioningProvider();
    return new GravitinoNodePartitioningProvider482(nodePartitioningProvider);
  }

  @Override
  public ConnectorPageSourceProviderFactory getPageSourceProviderFactory() {
    Connector internalConnector = catalogConnectorContext.getInternalConnector();
    ConnectorPageSourceProviderFactory internalConnectorPageSourceProviderFactory =
        internalConnector.getPageSourceProviderFactory();
    return memoryContext ->
        new GravitinoDataSourceProvider(
            internalConnectorPageSourceProviderFactory.createPageSourceProvider(memoryContext));
  }
}
