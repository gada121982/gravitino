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
package org.apache.gravitino;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.gravitino.meta.TagEntity;

/**
 * Optional store capability for reading the tags of a table and of everything it inherits from in a
 * fixed number of queries, however many columns the table has.
 */
public interface SupportsTableTagLookup {

  /**
   * Reads the tags assigned directly to a table, to each of its columns, to its schema and to its
   * catalog.
   *
   * <p>The result is empty when the store does not hold the table, or when the columns it holds are
   * not exactly {@code columnNames}. The stored columns are then out of date, and have to be
   * refreshed from the source catalog before their tags can be trusted.
   *
   * @param table the full table identifier, with the names as the store holds them
   * @param columnNames the names of all columns that the table has now
   * @return the tags keyed by the identifier of the object they are assigned to. Every one of these
   *     objects has an entry, which is an empty list if the object has no tags.
   * @throws IOException if the lookup fails
   */
  Optional<Map<NameIdentifier, List<TagEntity>>> listTableTags(
      NameIdentifier table, Set<String> columnNames) throws IOException;
}
