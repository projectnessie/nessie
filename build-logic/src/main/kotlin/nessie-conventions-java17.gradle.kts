/*
 * Copyright (C) 2024 Dremio
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Conventions for projects being consumed by downstream clients and projects that still run on
// Java 17, for example the tests of Iceberg's iceberg-nessie module, which use
// nessie-jaxrs-testextension.
//
// Only the main source set targets Java 17. All other source sets (tests, benchmarks, etc.) target
// Java 21, because they may depend on Java 21 modules.

plugins { id("nessie-common-java") }

tasks.withType<JavaCompile>().configureEach {
  options.release = if (name == "compileJava") 17 else 21
}
