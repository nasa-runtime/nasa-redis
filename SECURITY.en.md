# Security policy

[中文](SECURITY.md) | [English](SECURITY.en.md)

## Supported scope

Security maintenance covers the latest published version. Existing Maven Central artifacts cannot be replaced;
updates require a new patch version.

## Reporting vulnerabilities

Report vulnerabilities privately through [GitHub Security Advisories](https://github.com/nasa-runtime/nasa-redis/security/advisories/new).
Include affected versions, impact, reproduction conditions, and suggested mitigation. Do not open a public issue or
disclose directly exploitable details before the security update is available. Maintainers assess the impact, prepare
the response, and coordinate disclosure. Use GitHub Issues for ordinary defects and feature requests.

## Security boundaries

- Deployments own Redis authentication, ACLs, TLS, network isolation, credential rotation, and backups. Never place
  credentials in logs, issues, examples, or public configuration.
- RedisJob and RedisPartition use leases and fencing to prevent stale instances from committing Redis control state.
  They cannot revoke effects already sent to databases, messaging systems, or remote APIs. Handlers must use stable business idempotency keys.
- RedisJob sources and namespaces determine routing. Authorize callers for the selected source, job and operation, and restrict Redis access per source. Knowing a Run ID or reading a token grants no control rights.
- RedisJob's cross-language JSON mapping rejects JVM type metadata by default. Incompatible `contractRevision`,
  `schemaId`, or `codec` must reject execution, without bypassing contract checks.
- Nonce counters cover only their configured idempotency window and are not permanent event ledgers. Window length,
  Redis durability, and business reconciliation must satisfy the retention needs of balances and quotas.
- Locks and partition ownership grant time-limited authority. Operations that may outlast a lease must renew it and
  recheck authority before committing; prior ownership is not permanent authorization.
- PARTITION record execution authority and acknowledgment responsibility belong to the current process and source
  generation. Authority frozen before a read follows the Task, retry, and acknowledgment chain. An invalid snapshot
  cannot borrow a newer holder or generation. This state is not a durable cross-process business ledger; takeover and
  restart still require stable-event deduplication.
- `source/group/stream` divide local execution and count budgets. They do not provide tenant security isolation,
  byte-level memory isolation, or external transactions. Same-plan, same-key ordering spans domains; PROXY and PARTITION
  provide no ordering or acknowledgment coordination with each other.
- Shutdown timeout can end a Claim's ownership wait but does not finish running ACK/PEL, recovery, or business effects.
  Registration and capacity remain held until actual return and cleanup. Business idempotency still governs late effects.
