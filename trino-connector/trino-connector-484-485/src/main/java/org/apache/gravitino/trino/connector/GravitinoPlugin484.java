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

import org.apache.gravitino.client.GravitinoAdminClient;

/** The Trino 484-485 plugin entry point. */
public class GravitinoPlugin484 extends GravitinoPlugin {

  /** Constructs the plugin Trino loads. */
  public GravitinoPlugin484() {
    super();
  }

  /**
   * Constructs the plugin with a given Gravitino client.
   *
   * @param client the Gravitino admin client
   */
  public GravitinoPlugin484(GravitinoAdminClient client) {
    super(client);
  }

  @Override
  protected GravitinoConnectorFactory createConnectorFactory(GravitinoAdminClient client) {
    return new GravitinoConnectorFactory484(client);
  }
}
