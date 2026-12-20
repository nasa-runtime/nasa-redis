# Public delivery checklist

[中文](RELEASE-CHECKLIST.md) | [English](RELEASE-CHECKLIST.en.md)

This checklist covers the public nasa-redis contract and immutable registry artifacts. Maintainers must explicitly
authorize an upload; a successful local build does not grant upload authorization.

## Product contract

- The root README introduces the value, architecture, safety ordering, boundaries, and prerequisites on its first screen.
- Decentralized RedisJob scheduling/Fanout and RedisPartition ownership/keyed execution have independent architecture
  explanations, consistent with the POM description and public Javadoc.
- The [Java, Go and Rust guide](REDIS-JOB-INTEROP.en.md), both READMEs and package Javadoc agree on source and layout identity, submission, Run lookup, lease loss, Fanout coordinator scope and nonce retention.
- Consumption modes are PROXY/PARTITION only. PARTITION source/group/stream semantics agree across the README introduction,
  execution-domain section, POM, and Javadoc, including domain counts, fixed shares, cross-domain key order, and shared backends.
- Default scope, explicit Runner restrictions, full-topology preflight, mode migration, and in-flight ownership drain agree
  with configuration and public APIs.
- [RedisJob](REDIS-JOB.en.md) and [RedisPartition](REDIS-PARTITION.en.md) correctly describe state machines, defaults,
  metrics, failures, and excluded capabilities.
- Javadoc, examples, keys, POM description, dependencies, licenses, SCM, and issue links agree.
- Chinese and English entry points, defaults, and failure boundaries agree. The minimum JDK is 21 with no upper build gate;
  artifacts retain Java 21 bytecode.
- Public text describes the current contract without internal development labels, execution history, tool attribution,
  temporary diagnostics, or obsolete entry points.
- Check Markdown, Javadoc, Java/Lua comments, configuration, and POM metadata. Use semantic headings rather than internal
  numbering or issue-resolution labels; preserve actual API, protocol, and business-state identifiers.
- Keep the project-independence statement, both license texts, private security reporting, and contribution requirements readable.

## Final archives

Compare Maven Central metadata and existing GitHub Releases/tags to establish the version baseline and confirm the target
coordinate is unused. POM, README dependency, JAR filenames, embedded POM, Implementation-Version, and Javadoc title must
agree. Specification-Version follows Maven's major/minor convention and is not a patch-artifact identity.
The `v`-prefixed GitHub tag points to the delivery commit. Release dependencies must already be publicly available.

Build using the declared JDK and Maven requirements:

```bash
mvn -B -ntp clean verify
```

Inspect the generated main, sources, and Javadoc JARs directly:

- Confirm coordinates/version and embedded POM dependencies, licenses, SCM, and developer metadata.
- The main JAR includes runtime classes, Lua, configuration metadata, README, component guides, licenses, NOTICE,
  security policy, contribution guide, and this checklist.
- Read public documents and the embedded POM from the main JAR and compare them to the target commit. Sources match
  the runtime artifact; Javadoc explains partition execution, PEL recovery, acknowledgment boundaries, and usage.
- Sources and Javadoc archives include the same Chinese/English guides and licenses as the main JAR. Public APIs have
  complete entries and parameter/return descriptions matching their signatures.
- No archive includes local quality programs/output, machine logs, IDE metadata, secrets, credentials, or working directories.
- Package names, public configuration types, Spring AOT entry points, and examples agree. State when consumers must recompile.
- Compare digests of the final signed main, sources, Javadoc, and POM artifacts so Central and GitHub use identical files.

The `central-release` profile checks release coordinates/dependencies and signs at verify. Deploy uploads to Central and
requires prior explicit authorization. `autoPublish=false` requires completing publication separately; successful upload
is not proof of public availability.

## Upload order

1. Commit and push the target branch.
2. Wait for remote CI and verify the remote SHA, target commit, and tag target.
3. Obtain explicit maintainer authorization for these coordinates, version, commit, and destinations.
4. Upload and publish the Maven Central artifacts.
5. Read back the POM, all three JARs, signatures, and metadata; recheck embedded documentation, configuration, licenses, and digests.
6. Within the authorization, create the matching GitHub tag and Release. Describe current capabilities, requirements, and
   compatibility, and attach the same artifacts as Central.
7. Read back the tag target, Release state, and attachment digests and compare them with the verified Central version and commit.

Published Central versions cannot be overwritten. An omitted public artifact requires stopping delivery and choosing a
new patch version; local edits cannot change an already-published archive.
