# Contributing

[中文](CONTRIBUTING.md) | [English](CONTRIBUTING.en.md)

Before a substantial change, open a GitHub issue describing the problem, compatibility impact, and expected behavior.
Small changes with clear boundaries may be submitted directly as pull requests.

## Development environment

- JDK 21 or later
- Maven 3.6.3 or later

Maven accepts JDK versions in `[21,)`, without an upper bound. Keep `release=21` when building on a newer JDK so artifacts
retain their minimum Java requirement.
Source builds use Lombok `1.18.42`. Use JDK 21 or 25; other JDK compilers must be compatible with this annotation processor.

```bash
mvn -B -ntp clean verify
```

## Code requirements

- Infrastructure must remain independent of a particular business application. Spring configuration and lifecycle
  integration use explicit, verifiable public entry points.
- Explain binary and wire compatibility for public API changes.
- Write code comments in Chinese; preserve identifiers, protocol names, and configuration keys.
- Method comments include `业务作用` and accurately describe responsibility, boundaries, or safety significance. Explain
  meaningful parameters and return conditions, including failures, state changes, and side effects. With no explicit
  business parameters, write `参数说明: 无。`.
- Explain intent, invariants, design reasons, boundaries, and failure consequences instead of restating code. Critical
  steps involving protection, lease or authority checks, fencing, external effects, compensation, backoff, and durable
  commit before admission require an inline explanation of their reason and safety impact.
- Public comments and documents describe the current contract without tool attribution, development batches, execution
  records, temporary diagnostics, or obsolete entry points. API, protocol, configuration, and state names match the implementation.
- Organize documents, comments, and migration filenames by business meaning rather than internal batch or section labels.
  Git history records changes. Describe behavior and rejection conditions directly instead of using issue-resolution labels.
- Local quality code is for local use only and does not enter the public repository or product archives. Product code
  and public documentation do not depend on its entry points, filenames, or commands.
- Include only product source and public resources; exclude generated files, local tools and their output, IDE metadata,
  secrets, tokens, logs, and machine-specific configuration.

## Documentation and archives

README files, component guides, Javadoc, POM metadata, examples, and configuration form the public contract. Changes to
positioning, defaults, state ordering, compatibility, or failure semantics must update every affected entry point.
Follow the [public delivery checklist](RELEASE-CHECKLIST.en.md) and inspect the final archives for files, version, licenses,
and documentation rather than relying on the working tree.

## Changes and licensing

Commit messages explain what changed and why. Pull requests include a change summary, compatibility implications,
and usage boundaries. Contributions are provided under the project's `Apache-2.0 OR MIT` dual license.
