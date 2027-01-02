---
title: "Release Overview"
sidebar_position: 1
---

<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Release Overview

This guide covers the Apache Paimon Java release. Starting with 2.2,
PyPaimon ships with the matching [Paimon Rust release](https://github.com/apache/paimon-rust/blob/main/docs/src/release/creating-a-release.md).
The Rust release vote covers the Python SDK and its native extension.

| Your task | Guide | Result |
| --- | --- | --- |
| Manage a release candidate (RC) | [Creating a release](./creating-a-release.md) | A signed source archive, a closed Java staging repository, and a vote thread |
| Review a candidate | [Verifying a release candidate](./verifying-a-release-candidate.md) | An independent vote with the checks and environment recorded |
| Publish an approved candidate | [Publishing a release](./publishing-a-release.md) | Public artifacts, documentation, release notes, and announcement |

## Release lifecycle

1. The Release Manager (RM) agrees the scope with the community and creates a
   signed RC tag.
2. GitHub Actions packages convenience artifacts. The RM signs and stages the
   Java artifacts and source archive from the same tag.
3. Community members independently verify the candidate and vote. The RM
   records the result.
4. After approval, the RM publishes the approved artifacts and updates the
   documentation and website before announcing the release. A failed
   candidate needs a new RC number and a new vote.

The process follows the [ASF Release Policy](https://www.apache.org/legal/release-policy.html)
and [ASF Release Distribution Policy](https://infra.apache.org/release-distribution.html).

:::warning Preserve the approved candidate

The signed source archive is the Apache release. Maven packages are
convenience artifacts. Promote the source archive and closed Java repository
approved by the vote without rebuilding or replacing them.

:::

## Release model

| Deliverable | Candidate | Published location |
| --- | --- | --- |
| Paimon source | `apache-paimon-PAIMON_VERSION-src.tgz`, `.asc`, `.sha512` | ASF distribution |
| Java convenience artifacts | Maven artifacts built in the JDK 8, 11, and 17 lanes | Apache Nexus staging, then Maven Central |

### Java build matrix

The three Java lanes are different release targets, not interchangeable build
JDKs:

| JDK | Maven profiles and scope | Main artifacts |
| --- | --- | --- |
| 8 | `spark3,flink1` and the default reactor | Paimon core, Flink 1.x, Spark 3.x, Hive, filesystems, bundles, and other Java 8 artifacts |
| 11 | `flink2` plus `paimon-iceberg` | Flink 2.x, `paimon-flink2-common`, and Iceberg integration |
| 17 | `spark4` | Spark 4.x and its Scala 2.13 common artifacts |

Each lane must use the matching JDK. Building everything on JDK 17 with a lower
compiler target is not a substitute for running the JDK 8 and JDK 11 lanes.

## GitHub Actions release workflow

The release process uses the
[Release workflow](https://github.com/apache/paimon/actions/workflows/release.yml)
to package the JDK 8, JDK 11, and JDK 17 Java lanes from every
signed RC tag. The Java lanes are merged into one unsigned Maven repository
image. The RM downloads that image, signs it, and stages it in Nexus. The RM
also creates and signs the ASF source archive locally from the same tag.
The RM's GPG private key is never stored in GitHub Actions.

The workflow has the following contract:

| Job | Required behavior |
| --- | --- |
| Validation | Require an RC tag named `release-PAIMON_VERSION-rcN` or a final tag named `release-PAIMON_VERSION`, where `PAIMON_VERSION` exactly equals the root Maven `project.version` |
| Java 8 | Use Temurin 8 to deploy the default reactor with Spark 3 and Flink 1 into a local Maven repository image |
| Java 11 | Use Temurin 11 to deploy Flink 2 and Iceberg into a local Maven repository image |
| Java 17 | Use Temurin 17 to deploy Spark 4 into a local Maven repository image |
| Java repository | Require every deploy-enabled effective-POM project and its POM, main JAR, and source JAR; retain Javadoc JARs where Maven produces them; merge all three lanes; reject conflicting coordinates; then upload the complete unsigned Maven repository image, checksums, manifests, and logs |

Before packaging, every Java lane runs Maven Enforcer's
`requireReleaseVersion` and `requireReleaseDeps` rules over its complete reactor
scope. The latter includes transitive dependencies. Any remaining
`-SNAPSHOT` project, parent, direct dependency, or transitive dependency is a
release blocker.

After tag validation, the Java jobs run in parallel. They use
`-Dgpg.skip=true`, deploy only to runner-local file repositories, and never
receive Nexus credentials or a GPG private key. The combined repository image
contains POMs, main artifacts, source JARs, Javadoc JARs produced by Maven, and
Maven-generated checksums. Scala-only and wrapper modules may not produce a
Javadoc JAR. The image is the input to the RM's local signing and Nexus
staging steps.

## Responsibilities and handoffs

| Owner | Responsibility | Evidence to hand off |
| --- | --- | --- |
| RM | Review relevant CI results and prepare an immutable candidate | Signed tag, commit SHA, and release versions |
| GitHub Actions | Package Java lanes | Run URL, manifests, checksums, and logs |
| RM | Sign locally and stage the candidate | Source URL, signing-key fingerprint, and closed Nexus repository URL |
| Voters | Independently inspect, build, and test the source candidate | Vote with actual checks, platforms, tool versions, and any failures |
| RM | Tally the vote and publish after approval | Vote result, final tag, public downloads, and updated documentation |

The Java packaging lanes do not run the full test matrix. The RM reviews
relevant CI results before calling the vote, and voters report their own
source build and test scope. Packaging success alone is not release approval.
