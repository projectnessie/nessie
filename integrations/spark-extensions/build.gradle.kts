/*
 * Copyright (C) 2022 Dremio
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

import com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar

plugins {
  id("nessie-conventions-spark")
  id("nessie-shadow-jar")
  id("nessie-shadow-license-checks")
}

apply(from = layout.settingsDirectory.file("gradle/license/licensee.gradle.kts"))

tasks.named<VerifyNessieLicenseAttribution>("verifyLicenseAttribution") {
  // The producer includes only Nessie-owned JARs; runtime policy still checks external
  // dependencies.
  allowEmptyExternalInventory.set(true)
}

val sparkScala = getSparkScalaVersionsForProject()

val nessieQuarkusServer = configurations.create("nessieQuarkusServer")

dependencies {
  // picks the right dependencies for scala compilation
  forScala(sparkScala.scalaVersion)

  implementation(nessieProject("nessie-cli-grammar"))
  implementation(project(":nessie-spark-extensions-base_${sparkScala.scalaMajorVersion}"))
  compileOnly("org.apache.spark:spark-sql_${sparkScala.scalaMajorVersion}") {
    forSpark(sparkScala.sparkVersion)
  }
  compileOnly("org.apache.spark:spark-core_${sparkScala.scalaMajorVersion}") {
    forSpark(sparkScala.sparkVersion)
  }
  compileOnly("org.apache.spark:spark-hive_${sparkScala.scalaMajorVersion}") {
    forSpark(sparkScala.sparkVersion)
  }
  implementation(nessieClientForIceberg())
  implementation(nessieProject("nessie-notice"))

  if (sparkScala.sparkMajorVersion == "3.3") {
    implementation(platform(libs.jackson.bom))
    testFixturesImplementation(platform(libs.jackson.bom))
  }

  testFixturesApi(project(":nessie-spark-extensions-basetests_${sparkScala.scalaMajorVersion}"))

  val versionIceberg = libs.versions.iceberg.get()
  testFixturesImplementation("org.apache.iceberg:iceberg-nessie:$versionIceberg")
  testFixturesImplementation(
    "org.apache.iceberg:iceberg-spark-${sparkScala.sparkMajorVersion}_${sparkScala.scalaMajorVersion}:$versionIceberg",
  )
  testFixturesImplementation(
    "org.apache.iceberg:iceberg-spark-extensions-${sparkScala.sparkMajorVersion}_${sparkScala.scalaMajorVersion}:$versionIceberg",
  )
  testFixturesImplementation("org.apache.iceberg:iceberg-hive-metastore:$versionIceberg")
  testFixturesImplementation("org.apache.iceberg:iceberg-aws:$versionIceberg")
  intTestRuntimeOnly(libs.hadoop.client) {
    exclude("org.slf4j", "slf4j-reload4j")
  }
  intTestRuntimeOnly(libs.hadoop.aws) {
    exclude("software.amazon.awssdk", "bundle")
  }
  intTestRuntimeOnly(platform(libs.awssdk.bom))
  intTestRuntimeOnly("software.amazon.awssdk:apache-client")
  intTestRuntimeOnly("software.amazon.awssdk:s3-transfer-manager")
  intTestRuntimeOnly("software.amazon.awssdk:dynamodb")
  intTestRuntimeOnly("software.amazon.awssdk:glue")
  intTestRuntimeOnly("software.amazon.awssdk:kms")
  intTestRuntimeOnly("software.amazon.awssdk:sts")

  testFixturesRuntimeOnly(libs.logback.classic)
  testFixturesImplementation(libs.slf4j.log4j.over.slf4j) {
    version { require(libs.versions.slf4j.compat.get()) }
  }
  testFixturesImplementation("org.apache.spark:spark-sql_${sparkScala.scalaMajorVersion}") {
    forSpark(sparkScala.sparkVersion)
  }
  testFixturesImplementation("org.apache.spark:spark-core_${sparkScala.scalaMajorVersion}") {
    forSpark(sparkScala.sparkVersion)
  }
  testFixturesImplementation("org.apache.spark:spark-hive_${sparkScala.scalaMajorVersion}") {
    forSpark(sparkScala.sparkVersion)
  }
  // ITParser creates the parser of this Spark variant
  intTestCompileOnly("org.apache.spark:spark-sql_${sparkScala.scalaMajorVersion}") {
    forSpark(sparkScala.sparkVersion)
  }

  testFixturesApi(platform(libs.junit.bom))
  testFixturesApi(libs.bundles.junit.testing)

  testFixturesApi(nessieProject("nessie-object-storage-mock"))
  testFixturesApi(libs.nessie.runner.common)

  nessieQuarkusServer(nessieProject("nessie-quarkus", "quarkusRunner"))
}

val ideaSyncActive =
  providers.systemProperty("idea.sync.active").map(String::toBoolean).orElse(false)

val syncSharedSrcIntTest =
  tasks.register<Sync>("syncSharedSrcIntTest") {
    into(layout.buildDirectory.dir("shared-src/intTest"))
    from(layout.settingsDirectory.dir("integrations/spark-extensions/shared/src/intTest"))
  }

sourceSets.intTest {
  java.srcDir(syncSharedSrcIntTest.map { t -> t.destinationDir.resolve("java") })
  resources.srcDir(syncSharedSrcIntTest.map { t -> t.destinationDir.resolve("resources") })
}

forceJavaVersionForTests(sparkScala.runtimeJavaVersion)

tasks.named<ShadowJar>("shadowJar").configure {
  dependencies {
    include(dependency("org.projectnessie.nessie:.*:.*"))
    include(dependency("org.projectnessie.nessie-integrations:.*:.*"))
  }
}

tasks.named<Test>("intTest").configure {
  // Spark keeps a lot of stuff around in the JVM, breaking tests against different Iceberg
  // catalogs, so give every test class its own JVM
  forkEvery = 1
  inputs.files(nessieQuarkusServer)
  val execJarProvider =
    configurations.named("nessieQuarkusServer").map { c ->
      val file = c.incoming.artifactView {}.files.first()
      listOf("-Dnessie.exec-jar=${file.absolutePath}")
    }
  val javaLauncher = javaToolchains.launcherFor { languageVersion.set(JavaLanguageVersion.of(21)) }
  val javaExec = javaLauncher.map { "-Djava-exec=${it.executablePath}" }
  jvmArgumentProviders.add(
    CommandLineArgumentProvider { execJarProvider.get() + listOf(javaExec.get()) },
  )
}
