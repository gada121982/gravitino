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
plugins {
  `java-library`
  `maven-publish`
}

// This module supports Trino versions 484-485. The connector SPI is close to the one of 482-483:
// the module compiles the sources of that range and replaces the classes that Trino 485 broke
// (a memory context for page source providers and merge sinks, finishMerge returning the output
// metadata). Everything shared by the version-segment modules is configured in segment.gradle.
//
// Trino 485 is not released: build against a local build of it with
//   -PtrinoArtifactVersion=485-SNAPSHOT -Dmaven.repo.local=<the Maven repository it was installed to>
extra["minTrinoVersion"] = 484
extra["maxTrinoVersion"] = 485
extra["defaultTrinoVersionIsMin"] = false

dependencies {
  // As in 482-483: remote-task results are serialized with Jackson Blackbird for classes defined
  // by this plugin, and the plugin classloader does not see Trino's own copy of the module.
  runtimeOnly("com.fasterxml.jackson.module:jackson-module-blackbird:2.22.0")
}

// Sources of the 482-483 range that this module has its own version of (src/main/java).
val replacedSources =
  listOf(
    "src/common-482-483/main/java/org/apache/gravitino/trino/connector/GravitinoPageSinkProvider.java",
    "trino-connector-482-483/src/main/java/org/apache/gravitino/trino/connector/GravitinoConnector482.java",
    "trino-connector-482-483/src/main/java/org/apache/gravitino/trino/connector/GravitinoConnectorFactory482.java",
    "trino-connector-482-483/src/main/java/org/apache/gravitino/trino/connector/GravitinoMetadata482.java",
    "trino-connector-482-483/src/main/java/org/apache/gravitino/trino/connector/GravitinoPlugin482.java"
  )

sourceSets {
  main {
    java {
      srcDirs(
        "../src/common/main/java",
        "../src/common-480-483/main/java",
        "../src/common-482-483/main/java",
        "../trino-connector-482-483/src/main/java"
      )
      exclude { element ->
        replacedSources.any { element.file.invariantSeparatorsPath.endsWith("/trino-connector/$it") }
      }
    }
  }
  test {
    java.srcDirs("../src/common/test/java", "../src/common-482-483/test/java")
    resources.srcDirs("../src/common/test/resources")
  }
}

apply(from = "../segment.gradle")
