# RedisJob architecture and operations

[中文](REDIS-JOB.md) | [English](REDIS-JOB.en.md)

RedisJob is the Redis-native distributed scheduler in `nasa-redis`. Definitions, Runs, Streams, leases, and recovery
indexes form its control plane. It needs neither an application leader nor a separate database or scheduling service.
Use it for periodic work, idempotent manual triggers, serial jobs, bounded retries, leased long-running work, and Fanout
that partitions a root's input across currently compatible executors.

## RedisJob and counters across Java, Rust and Go

Use the same Redis source `primary`, namespace `billing`, manual job `wallet-sweep` and JSON schema `wallet-sweep`. Retry request `settle-42` with its original payload to recover the same Run ID while the record exists.

| Client | Submit the request | Decrement a Hash field by zero |
| --- | --- | --- |
| Java | `scheduler.triggerJson("wallet-sweep", "settle-42", params)` | `proxy.hDecrByIdempotent(key, field, 0L, nonce)` |
| Rust | `control.trigger(&definition, "settle-42", &payload).await?` | `client.h_decr_by_idempotent(key, field, 0, nonce).await?` |
| Go | `profile.ManualFire(ctx, definition, "settle-42", payload)` | `counter.HDecrBy(ctx, key, field, nonce, 0)` |

For shared counters, use the Java-compatible profile and the same layout marker (`redisProxy` for `primary`). A retry returns the original value. Keep Fanout cancellation and cleanup under one compatible coordinator implementation per source and namespace. See [setup, handlers, permissions and failure outcomes](REDIS-JOB-INTEROP.en.md).

### From submission to takeover

1. Point the same source at the same Redis data on all three clients. Match the protocol version, namespace, schedule shard count, Fanout bucket count, dispatch group and notification mode. Give each replica its own identity. Match worker, contract revision, schema and codec on executors.
2. Save the `qualifier`, `namespace`, job name, `requestId` and Run ID. Retry an uncertain submission with the original request. Read `scheduler.findRun("wallet-sweep", runId)` and wait for a terminal state to determine the outcome.
3. After executor loss, wait for lease expiry and a new claim. Call `context.checkpoint()` before writing from a Java handler. Downstream systems must deduplicate the action and reject stale `attemptToken` values. Use the stable `executionKey` for each Fanout shard.
4. Check `scheduler.namespace()`, `scheduler.health()` and `scheduler.metrics()` per source. If capacity or routing is unexpected, inspect effective overrides before proceeding. Never resubmit on the default source as a fallback.

## Capabilities and boundaries

The runtime supports Spring six-field Cron, fixed rate, fixed delay, manual triggers; `SERIAL_QUEUE`,
`DISCARD_IF_RUNNING`, and `PARALLEL`; `DO_NOTHING`, `FIRE_ONCE_NOW`, and `CATCH_UP` misfire handling;
request-ID idempotency, finite retries, Handler timeouts, cooperative cancellation, lease renewal, `attemptToken` fencing,
PEL takeover, and visibility redispatch. Fanout includes capability selection, receipts, redelivery, reassignment,
root cancellation, terminal aggregation, and bounded cleanup. Redis standalone and Cluster and JSON/PROTOBUF/RAW are supported.

It does not provide external exactly-once effects, cross-slot transactions, automatic fencing of external resources
during a partition, unlimited history, permanent idempotency or a graphical console.

The JAR provides the Java runtime. Go services import `nasa/nadis/job` and Rust applications enable `redis-job` on `nasa`. All three share definitions, Runs and leases in Redis while managing their own connections and executors.

## Migrating old key layouts

Source ID is part of every current RedisJob route and stable identity. Older schedule/registry/Fanout hash tags without
a qualifier form a separate control plane from `<qualifier>:<namespace>`. Keeping the namespace does not discover or adopt
old definitions or Runs, and no online migration is provided.

`RedisJobIdentifiers` includes qualifier in scheduled/manual IDs and Fanout execution keys. `RedisJobKeyspace` requires
qualifier. Enable Jobs through `@EnableRedisJob` in addition to Redis infrastructure; each `@RedisJob` must declare a
qualifier. There is no default Scheduler Bean or `nasa.redis.job.qualifier`. Direct construction freezes the source from
the supplied Proxy. Custom `RedisJobContext` implementations must provide `qualifier()` and generic `TypeReference` decoding.

Pause old triggers, await terminal Runs and Fanout, stop every old node, confirm scanning has stopped, then start the new
keyspace and register definitions. If work cannot drain, cancel it and establish its external effects first. Deduplicate
late events with layout-independent business IDs because old and new stable IDs differ. Archive historical records offline;
do not copy active Runs, leases, or messages while both layouts run.

## Runtime architecture

### Components and atomic domains

| Component | Responsibility |
| --- | --- |
| `@EnableRedisJob` and infrastructure configuration | Bind configuration/hints, sole manager, and registrar; no source Scheduler by itself |
| `RedisJobAnnotationRegistrar` | Discover annotations after singleton creation, validate signatures/contracts, register by qualifier |
| `RedisJobSchedulers` | Create independent source runtimes and manage start/stop/close; drain/activate remain per source |
| `RedisJobScheduler` | Registration, triggers, pause/resume/cancel/delete, queries, health, and bounded scans |
| `RedisJobRepository` and Lua | Definitions, Runs, Dispatch, visible/lease indexes, serial slots, wait queues, and GC in schedule slots |
| `RedisJobDispatcher` | Start gates, Handler execution, finish/retry, and PEL takeover |
| `RedisJobExecutorRegistry` | Immutable layout, heartbeats, capabilities, and evidence of unavailable nodes in the registry slot |
| `RedisJobFanoutCoordinator` | Transfer root completion authority, commit shards, then publish delivery |
| `RedisJobFanoutDispatcher` | Subscribe, read authoritative shards, persist acceptance, and claim execution |
| `RedisJobFanoutMonitor` | Receipt/ready/lease/root/capability/GC recovery, routing, aggregation, and cleanup |
| `RedisJobLeaseRenewer` | Renew ordinary and shard leases; subtract RTT and clock allowances from local deadlines |

Schedule, registry, and Fanout bucket slots are separate atomic domains. Each Lua script touches one hash tag.
Deterministic IDs, durable intents, idempotent result codes, and watchdog recovery connect them. Local queues and Pub/Sub
reduce latency but do not replace durable Runs, shards, or indexes.

### Ordinary jobs

```text
Register definition -> shard Schedule ZSET -> scan candidate
 -> Lua checks logical time and creates Run -> Dispatch + visible index
 -> start gate: owner / attemptToken / lease / serial slot
 -> Handler -> finish: retry wait or terminal state
 -> expired leases, visible records, and PEL independently drive recovery
```

A process scans only shards referenced by its registered jobs. Concurrent scans CAS the logical time and Run identity.
The Dispatch Stream has an approximate `MAXLEN` of 100000 per Worker Stream; `visible` reconstructs missing/trimmed
messages, `leases` indexes authority deadlines, and `XAUTOCLAIM` recovers dead consumers.
All layers may observe a Run repeatedly, so delivery is at-least-once. Protocol/contract rejection XACKs and XDELs the
current dispatch message; the durable Run and visible index retain the responsibility to find a compatible executor.

### Fanout

```text
Root RUNNING -> freeze compatible Registry snapshot -> durable schedule intent / FANOUT_CREATING
 -> bucket root + bounded shard batches -> bucket commit
 -> schedule root WAITING_CHILDREN -> inbox envelopes + receipt deadlines -> targeted notification
 -> durable acceptance -> shard attempts -> aggregate bucket terminal state -> reconcile ordinary root
```

1. `prepare_fanout_root.lua` persists Fanout ID, snapshot identity, shard count, and creation deadline. Completion authority
   leaves the ordinary Handler, which must no longer use normal finish.
2. `fanout_begin.lua`, `fanout_add_shards.lua`, and `fanout_commit.lua` create and publish the complete bucket. Stable
   identities permit replay after unknown outcomes.
3. `finish_fanout_root.lua` transitions the ordinary root to `WAITING_CHILDREN`. Only then does `fanout_deliver_batch.lua`
   persist inbox envelopes and receipt deadlines before publishing wakeups.
4. If a deletion fence blocks root transition after bucket commit, move the bucket to `CANCELLING` before a watchdog can
   grant new shard execution. The ordinary root waits for the bucket's actual terminal result.
5. Root watchdogs reconcile interrupted stages. Bucket aggregation precedes idempotent ordinary-root completion.

Java Workers do not poll Fanout inbox with `XREADGROUP`. They subscribe to target channels, then use
`fanoutId/seq/assignmentEpoch` to re-read the durable shard and apply accept/start gates. Receipt/ready indexes repeat
lost wakeups; lease/root watchdogs recover stale attempts and incomplete batches. Stable inbox IDs support receipts,
atomic old-assignment withdrawal, and terminal cleanup.

An accepted shard without a local Handler slot retains its assignment during `fanout-capacity-wait-ms`, postpones ready,
and clears ordinary wakeup counts. Capacity pressure is not node failure and does not produce `SKIPPED` or consume
failure assignments. After the window, non-strict policies may route to another compatible node with a separate capacity
budget. No candidate, unreadable capability evidence, or cooldown retains the assignment. Capacity moves advance
`assignmentEpoch`, not failure `assignmentCount`. `STRICT_SNAPSHOT` keeps the original target with bounded exponential backoff.

## Redis Cluster key routing

Every hash tag begins with `<qualifier>:<namespace>`. Even when two sources point to the same Redis with the same namespace,
their keys, Dispatch, Registry, and Fanout inbox remain disjoint. Qualifiers cannot contain `:` because concatenation would
make distinct qualifier/namespace pairs collide; namespaces may contain colons.

Schedule shard keys:

```text
rjob:{<qualifier>:<namespace>:<schedule-shard>}:schedule
rjob:{<qualifier>:<namespace>:<schedule-shard>}:job:<jobName>
rjob:{<qualifier>:<namespace>:<schedule-shard>}:run:<runId>
rjob:{<qualifier>:<namespace>:<schedule-shard>}:dispatch:<workerKey>
rjob:{<qualifier>:<namespace>:<schedule-shard>}:visible
rjob:{<qualifier>:<namespace>:<schedule-shard>}:leases
rjob:{<qualifier>:<namespace>:<schedule-shard>}:reaping
```

Registry slot:

```text
rjob:{<qualifier>:<namespace>:registry}:layout
rjob:{<qualifier>:<namespace>:registry}:executors
rjob:{<qualifier>:<namespace>:registry}:executor:<executorId>
rjob:{<qualifier>:<namespace>:registry}:capability:<workerName>
```

Fanout bucket selected deterministically from `fanoutId`:

```text
rjob:{<qualifier>:<namespace>:fanout:<bucket>}:root:<fanoutId>
rjob:{<qualifier>:<namespace>:fanout:<bucket>}:shard:<fanoutId>:<seq>
rjob:{<qualifier>:<namespace>:fanout:<bucket>}:inbox:<nodeIdentity>
rjob:{<qualifier>:<namespace>:fanout:<bucket>}:receipts
rjob:{<qualifier>:<namespace>:fanout:<bucket>}:ready
rjob:{<qualifier>:<namespace>:fanout:<bucket>}:lease
rjob:{<qualifier>:<namespace>:fanout:<bucket>}:roots
rjob:{<qualifier>:<namespace>:fanout:<bucket>}:gc
```

`RedisJobKeyspace` is the sole namespace/slot generator. Keys known before invocation are Lua `KEYS`; keys discoverable
only by atomically reading a same-slot index combine a canonical Java-generated prefix with the index member.
Once data exists, changing namespace, shard count, or bucket count in place would strand recovery state. Use a new namespace.

## Definitions, triggers, and concurrency

### Scheduling

| Declaration | Behavior |
| --- | --- |
| `cron` | Spring six-field Cron, logical times in `zone` |
| `fixedRateMs` | Advance a fixed logical grid independently of execution duration |
| `fixedDelayMs` | Schedule the next tick after the current Run becomes terminal |
| None of these | Manual `trigger(...)`/`triggerJson(...)` only |
| `trigger=FANOUT_ONLY` | Targeted Worker only, without independent schedule ticks |

Cron, fixed rate, and fixed delay are mutually exclusive. Manual triggers require a stable `requestId`; the same job and
ID resolve to the same Run and revalidate the parameter contract.

### Concurrency

| Policy | When a same-name Run holds authority |
| --- | --- |
| `SERIAL_QUEUE` (default) | Enter a bounded durable queue; continue in logical-time order after release |
| `DISCARD_IF_RUNNING` | Mark the new Run `SKIPPED` |
| `PARALLEL` | Runs independently compete for local and cluster capacity |

Start Lua owns the Redis serial slot for `(qualifier, namespace, jobName)` before submitting a Handler, covering threads
and distributed executors. Cron/fixed-rate ticks may create new durable Runs, but they remain `BLOCKED` while the slot is
occupied. Release dispatches the oldest waiter. `max-serial-backlog` and `serial-overflow-policy` bound overflow.

Fixed delay writes `now + fixedDelayMs` only after terminal completion. Use fixed rate + SERIAL_QUEUE for a fixed grid
without overlap, fixed delay for a post-completion interval, and DISCARD_IF_RUNNING to omit overlapping ticks.

### Misfires and definitions

| Policy | Missed logical times |
| --- | --- |
| `DO_NOTHING` | Skip past ticks and move into the future |
| `FIRE_ONCE_NOW` | Create one catch-up Run, then move into the future |
| `CATCH_UP` | Retain at most `max-catch-up-runs` recent ticks within `max-catch-up-window-ms` |

Recovery works after arbitrary idle duration. Fixed rate uses closed-form advancement preserving its anchor; Cron computes
the next tick from current time; fixed delay rebuilds from now. Time-calculation failures such as overflow increment
`redis_job_fire{ADVANCE_FAILED}` and skip that job without aborting other scans. CATCH_UP starts at its window lower bound
rather than iterating every old tick. A 100000-iteration budget bounds window enumeration; pathological combinations
advance like DO_NOTHING and count ADVANCE_FAILED.

Definitions persist monotonic `definitionRevision` plus canonical digest. Equal revision/different contents require
explicit conflict resolution. Use `RedisJobDefinition.builder().definitionRevision(...)` for rolling revisions;
the annotation does not expose this field.

## Authority, retries, and cancellation

`attempt` counts actual starts. `attemptToken` is a monotonic fencing token per job. Renewal, completion, and lease
recovery recheck owner and token together, preventing old processes from overwriting a newer attempt.

Call at long-loop boundaries, between batches, and before external effects:

```java
context.checkpoint();
```

Failure throws `RedisJobExecutionStoppedException`. Cancellation/timeouts are cooperative, not forced thread termination.
The default definition timeout is 120 seconds and global `max-run-duration-ms` is one hour; the lesser value signals
cancellation. Only Handler return permits timeout completion and serial-slot release. A Handler that ignores cancellation
retains capacity/slots until it returns or another authority condition invalidates it.

Persist ordinary `runId` or shard `executionKey` as an external idempotency key. A process can exit after an external write
but before Redis completion, requiring target uniqueness or conditional updates. Also compare `attemptToken` where the target supports fencing.

## Fanout capability and failure policies

Workers register `workerName`, `contractRevision`, `schemaId`, codec set, `nodeIdentity`, `startupId`, runtime, and heartbeat
revision. Snapshots choose live ACTIVE members with `fanoutReady=true` and an exactly compatible contract, sorted by stable
node identity. Multiple startups for one stable node resolve to its current valid member.

A logical heartbeat freezes request ID, state, in-flight count, and confirmed revision. Unknown responses replay the
identical payload. A state transition first resolves the old request, then uses a new ID; in-flight counts are sampled next
period. One request advances the revision once. Expired server records or revisions advanced by another authority reject
renewal and require reregistration or closed admission.

Startup/activation close ordinary and Fanout dispatch until an ACTIVE heartbeat confirms a continuous revision.
Uncertainty in heartbeat, reregistration, or opening closes both and targets DRAINING. Periodic work resolves pending
requests and closure; reopening requires explicit `activate()`.

`RedisJobPartitioners.balanced()` creates one ordered contiguous shard per snapshot member, retaining empty shards when
input is smaller than membership. A custom partitioner must return exactly that many shards.

### Acceptance and redelivery

| Annotation parameter | Default | Meaning |
| --- | --- | --- |
| `fanoutReceiptTimeoutMs` | `2000` | Wait for durable acceptance after each notification |
| `fanoutReceiptMaxRetries` | `3` | Additional notifications after the first |
| `fanoutFailurePolicy` | `REASSIGN_ON_FAILURE` | Outcome after exhausted delivery or execution failure |

`fanout_accept_shard.lua` validates assignment and persists receipt before Pub/Sub signals the root. Signals only shorten
latency; durable shard state and receipt deadline are authoritative. Every timeout checks acceptance before increasing the
notification count. One lost Pub/Sub message cannot by itself establish target failure.

| Policy | Outcome |
| --- | --- |
| `REASSIGN_ON_FAILURE` | Choose another compatible member within assignment limits; advance epoch, retain seq and executionKey |
| `STRICT_SNAPSHOT` | Keep the frozen target until completion, cancellation, or root timeout |
| `BEST_EFFORT` | Mark unexecutable shards SKIPPED and let others continue |

A skipped shard produces bucket `PARTIAL_FAILED`. Public `RedisJobState` has no such value, so the ordinary root is `FAILED`
with `resultCode=PARTIAL_FAILED`; inspect both fields. Cancelling WAITING_CHILDREN first puts the bucket into cancelling,
stops new authority, and passes cancellation through renewals. Reconcile the ordinary root after the bucket converges.

### Capacity pressure versus unavailable nodes

After durable acceptance, full `handlerCapacity` creates capacity evidence and postpones ready. It does not increment
`node-unready-evidence-count`, mark FANOUT_UNREADY, or make BEST_EFFORT skip a shard.
If notification congestion prevents that marker and `ready-max-wakeups` expires, check compatible membership first:
a live target follows capacity handling; an unreadable snapshot extends waiting; a confirmed missing target consumes failure policy.

All policies retain assignment during the capacity window. Afterward, STRICT_SNAPSHOT keeps the target; non-strict policies
can move to another compatible live member. Capacity moves increase epoch but not failure count. No candidate or a
cooldown extends the current window.

A capacity burst permits at most `fanout-max-assignments - 1` successful moves, followed by at least
`fanout-capacity-wait-ms × fanout-max-assignments` of silence before another bounded probe window. A truly missing target
clears capacity state and returns to failure accounting. A shard already at its failure limit retains only one
atomically evidenced capacity escape, then enters `AWAITING_CAPABILITY` rather than rotating forever.

Observe `capacityDeferredAt`, `capacityRouteCount`, `capacityRouteBlockedAt`, and `capacityRouteTotal` for wait start,
burst use, cooldown start, and lifetime moves respectively. The total is observational only.

## Cross-language parameter contracts

| Codec | Java behavior | Other runtimes |
| --- | --- | --- |
| `JSON` | Dedicated ObjectMapper, Default Typing disabled, concrete Worker parameter type | Plain JSON without JVM type metadata |
| `PROTOBUF` | `rawParameter()` returns bytes without interpreting message types | Decode the agreed schema |
| `RAW` | Preserve bytes | Interpret according to the business contract |

Each parameter carries contract revision, schema, and codec. Incompatible executors are excluded; ordinary start rechecks
definition revision and parameter contract. `wire.json.default-typing` must be false at startup. Job JSON does not inherit
RedisProxy's serializer typing and recursively rejects `@class` and `@type`.

### Complex and generic parameters

Class and TypeReference decoding share the same safe mapper, length limits, and metadata gates:

```java
// 非泛型参数
WalletSweepShard shard = context.parameter(WalletSweepShard.class);

// 集合、Map、泛型 DTO 与嵌套复杂对象
List<WalletSweepItem> items = context.parameter(new TypeReference<List<WalletSweepItem>>() {});
Map<String, List<WalletSweepItem>> groups =
        context.parameter(new TypeReference<Map<String, List<WalletSweepItem>>>() {});
```

Annotated generic method parameters retain their complete type instead of degrading elements to LinkedHashMap:

```java
/**
 * 业务作用：处理当前 Fanout 分片的钱包条目。
 * 参数说明: context 为分片上下文；items 为按完整泛型解码的条目。
 * 返回: 业务执行结论，由运行时依据当前执行权收敛分片。
 */
@RedisJob(name = "contract-wallet-sweep-worker", qualifier = "primary",
        trigger = RedisJobTrigger.FANOUT_ONLY)
public RedisJobResult sweepShard(RedisJobContext context, List<WalletSweepItem> items) { ... }
```

Registration rejects wildcards (`List<?>`, `Map<String, ?>`), unbound variables (`List<T>`, `T`), and raw List/Map,
because their element contract is not closed. Use `JsonNode` for a deliberately dynamic JSON tree or rawParameter for
Protobuf/custom codecs. Cross-runtime compatibility also requires matching identity, heartbeats, capabilities, inbox,
receipts, fencing, and terminal-state protocols; decoding JSON alone is insufficient.

## Multiple sources

Explicit activation creates the shared manager without enumerating or precreating source Schedulers:

```java
@SpringBootApplication
@EnableRedis
@EnableRedisJob
public class Application {
}
```

Job identity is `(qualifier, namespace, jobName)` and every annotation specifies its source:

```java
/** 业务作用：在 primary 数据源执行结算清扫。参数说明: context 为当前 Run。返回: 当前执行的业务结论。 */
@RedisJob(name = "settle-sweep", qualifier = "primary", cron = "0/30 * * * * *")
public RedisJobResult onPrimary(RedisJobContext context) { ... }

/** 业务作用：在 match 数据源执行结算清扫。参数说明: context 为当前 Run。返回: 当前执行的业务结论。 */
@RedisJob(name = "settle-sweep", qualifier = "match", cron = "0/30 * * * * *")
public RedisJobResult onMatch(RedisJobContext context) { ... }
```

Sources independently own Schedulers, scanners, dispatch, renewal, Fanout monitors, Registry, control pools, and health.
Same-name jobs in different sources do not share pause/resume/trigger/query/conflict state. Fanout never crosses qualifier
or namespace, even if another source provides a same-name Worker.

`context.qualifier()` reports the language-independent ID: `primary`/`redisProxy` and `match`/`matchRedisProxy` resolve to
the same corresponding source, but external IDs omit the Spring Bean suffix.

Java accepts a single case-insensitive `RedisProxy` suffix and preserves the case of named sources.
Source input is limited to 1,024 bytes and the canonical ID to 128 ASCII characters. Pass a canonical ID
to `RedisJobKeyspace`. Case variants of `primary`, any name ending in `RedisProxy` regardless of suffix case,
and Rust's registration alias `default` cannot serve as independent IDs.
The default Bean is `redisProxy`. Use canonical IDs such as `primary` and `archive` in per-source settings
and in Go and Rust calls. Pass the original name without applying `trim()`. Only ordinary ASCII spaces
may surround a source name. Proxy registration and lookup, scheduler selection and keyspace construction
reject control characters anywhere, including tabs, newlines, NUL and DEL.
Java rejects ambiguous names such as `primaryRedisProxy`,
`archiveRedisProxyRedisProxy` and `archive RedisProxy` before looking up a scheduler.
If the proxy is missing or belongs to a different source, Java refuses to create the scheduler or fall back to the default source.

### Stable identities

```text
runId        = digest(qualifier, namespace, jobName, logical time | MANUAL + requestId)
fanoutId     = digest(rootRunId, rootAttempt)
shardRunId   = digest(fanoutId, seq)
executionKey = qualifier + ":" + namespace + ":" + fanoutId + ":" + seq
```

Source IDs prevent a valid same-name task from another Redis from colliding in external idempotency storage.
Cross-language implementations must use the same identity construction and digest input order.
The first two fields of `snapshotDigest` are also qualifier and namespace.

### Source declarations and revalidation

Definitions, Runs, shards, Dispatch, and Fanout inbox envelopes persist `schedulerQualifier`.
Mismatch rejects execution with `SOURCE_MISMATCH` before authority is granted:

| Stage | Gate |
| --- | --- |
| Dispatch envelope | Compare declared source and count `redis_job_dispatch_envelope`; start Lua remains authoritative |
| Fanout inbox | Preserve source for recovery/audit/interoperability; Java notification handling validates the durable shard |
| Ordinary start | Both definition and Run sources must match, not just one |
| Fanout root | begin persists source; monitor counts mismatches and still converges/cleans up by root timeout |
| Fanout accept | Source, protocol, revision/schema/codec before durable receipt |
| Fanout start | Repeat accept checks plus derived fanoutId/seq/workerName/executionKey |
| Fanout finish | owner/token/assignment epoch plus executionKey and workerName before aggregation |

Rejected accept/start gates persist `rejectedCode`, `rejectedBy`, `rejectedExpectation`, and `rejectedAt`; a compatible
successful gate clears them. These fields are independent of `errorType`, which describes unresolved progression failures
such as NO_CAPABLE_EXECUTOR or LEASE_EXPIRED. Rejection does not directly change shard state; receipt and ready recovery
continue according to policy.

`errorType` clears on successful start and successful terminal completion. Failure/death/cancellation can retain unresolved
progression failures, but an ordinary Handler failure follows successful start and often has empty errorType.
Use `resultCode`/`resultSummary` as the primary failure explanation for both Runs and shards.

A frozen compatible snapshot does not prove compatibility after a rolling upgrade or restart. Accept validates before
promising execution. Raising contract revision, changing schema, or narrowing codecs intentionally rejects in-flight
shards at upgraded nodes. REASSIGN_ON_FAILURE retries receipts before selecting still-compatible older nodes; if none
remain, root wait timeout yields FAILED/WAIT_TIMEOUT. STRICT_SNAPSHOT waits for its original target until timeout.

For a contract change, `pause` root jobs cluster-wide and await terminal Fanout before upgrading.
`drain()` only stops this node's claims; its scans still create Runs that other nodes can execute, so drain cannot replace pause.
If work cannot drain, expect batch failures and observe `redis_job_fanout_accept{CONTRACT_MISMATCH}`.

Reregistering a definition from source B cannot overwrite a persisted source A even with the same digest.
Mismatched ordinary Runs become retained FAILED terminal records and leave visible instead of redispatching forever.
A key prefix is not source proof: foreign producers or operations tools may write into the wrong namespace.

### Immutable layout gate

Each source/namespace has a registry marker:

```text
rjob:{<qualifier>:<namespace>:registry}:layout
```

The fingerprint is `protocolVersion|qualifier|namespace|shardCount|fanoutBucketCount|dispatchGroup|pubsubMode`.
The first node writes atomically; all later nodes and runtimes must match before registering jobs/capabilities or starting threads.

```text
RedisJob layout mismatch for qualifier=primary namespace=settle;
this node=1|primary|settle|32|2|redis-job-executor|SHARDED;
already established=1|primary|settle|64|2|redis-job-executor|SHARDED
```

Different shard counts split definitions and triggers; different bucket counts split Fanout recovery; different consumer
groups duplicate consumption; different Pub/Sub modes create mutually invisible notification paths. These differences
cannot self-converge. Use a new namespace for layout changes.

Unknown sources fail without writing records to any source:

```text
unknown RedisJob qualifier: no-such-source; registered=redisProxy,matchRedisProxy;
RedisJob refuses to fall back to primary
```

Programmatic callers also select explicitly:

```java
RedisJobScheduler primary = RedisJobSchedulers.scheduler("primary");
RedisJobScheduler match = RedisJobSchedulers.scheduler("match");
```

Before startup, the annotation registrar collects definitions for the manager to start together. Once the manager
is running, the first call to `scheduler("archive")` waits for layout confirmation and startup. Concurrent calls
through `archiveRedisProxy` join that attempt. On success, callers receive the same scheduler and the new source
becomes visible in `all()` and `sourceIds()`.

If the layout conflicts or startup fails, all callers waiting on that attempt receive the same failure.
An active `primary` keeps scheduling. Check the connection and layout before retrying on `archive`.
Switching to `primary` would create a separate job. Empty or unknown IDs and access after shutdown are rejected.
One active manager owns static access per JVM. Finish closing the old context before creating a new manager; never
reuse old Scheduler references across contexts.

## Configuration

All properties are under `nasa.redis.job`:

| Property | Default | Purpose and constraints |
| --- | --- | --- |
| `enabled` | `false` | Job runtime switch |
| `namespace` | `default` | Job isolation and hash-tag routing |
| `application-name` | `application` | Executor application identity |
| `instance-identity` | Empty | Stable node identity; falls back to hostname |
| `protocol-version` | `1` | Ordinary Run protocol gate |
| `shard-count` | `64` | Schedule shards; immutable after data exists |
| `fanout-bucket-count` | `32` | Fanout buckets; immutable after data exists |
| `pubsub-mode` | `SHARDED` | Redis 7+; BROADCAST supports Redis 6.2 |
| `min-scan-interval-ms` | `50` | Minimum active scan interval |
| `max-scan-interval-ms` | `30000` | Maximum idle backoff |
| `schedule-rtt-allowance-ms` | `100` | Redis RTT allowance before declaring a misfire |
| `need-recompute-max-retries` | `3` | Recomputations per scan after concurrent logical-time changes |
| `scan-batch-size` | `100` | Index candidates per scan |
| `dispatch-group` | `redis-job-executor` | Ordinary Dispatch consumer group; must match within the namespace |
| `max-dispatch-attempts` | `20` | After repeated message reconstruction, mark NO_CAPABLE_EXECUTOR and use longest scan delay; reset on start |
| `executor-capacity` | `128` | Registered executor capacity |
| `handler-capacity` | `8` | Per-Worker ordinary limit and a separate shared Fanout limit; no greater than executor capacity |
| `lease-ms` | `30000` | Attempt lease duration |
| `lease-renew-ms` | `10000` | Renewal interval; lease covers two renewals plus pause allowance |
| `renew-rtt-allowance-ms` | `1000` | Deduction for a conservative local deadline |
| `clock-drift-allowance-ms` | `1000` | Clock-skew deduction |
| `max-tolerated-gc-pause-ms` | `1000` | Maximum process pause in lease safety checks |
| `max-run-duration-ms` | `3600000` | Cooperative cancellation, retry backoff, and first bounded shutdown wait; not a forced interrupt or final resource deadline |
| `visibility-timeout-ms` | `60000` | Dispatch recovery fallback; at least twice the lease |
| `heartbeat-ms` | `10000` | Executor heartbeat period |
| `executor-expire-ms` | `30000` | Expiry, covering at least two heartbeats |
| `node-unready-evidence-count` | `3` | Distinct roots evidencing one unavailable heartbeat generation; greater than one |
| `xautoclaim-min-idle-ms` | `30000` | PEL idle threshold between scan interval and visibility timeout |
| `max-serial-backlog` | `1000` | Per-job serial queue limit |
| `serial-overflow-policy` | `SKIP_OLDEST` | Queue overflow choice |
| `max-catch-up-runs` | `50` | Maximum recent catch-up Runs per idle recovery |
| `max-catch-up-window-ms` | `3600000` | Catch-up logical-time window |
| `fanout-max-members` | `512` | Maximum snapshot size |
| `fanout-delivery-batch-size` | `64` | Shards per delivery Lua operation |
| `fanout-max-total-parameter-bytes` | `16777216` | Entire Fanout parameter budget |
| `max-parameter-bytes` | `65536` | Per-Run or per-shard parameter bytes |
| `fanout-create-timeout-ms` | `60000` | Root-intent and bucket-commit deadline |
| `fanout-max-wait-ms` | `1800000` | Maximum root wait |
| `fanout-max-assignments` | `5` | Real-failure assignment limit; capacity bursts separately allow this value minus one |
| `ready-max-wakeups` | `3` | Accepted-but-not-started ordinary wakeups before checking liveness and selecting capacity/failure handling |
| `fanout-capacity-wait-ms` | `10000` | Local-capacity wait window before bounded routing to another compatible member |
| `fanout-cleanup-batch-size` | `100` | Shards per GC scan |
| `fanout-retention-ms` | `604800000` | Terminal Fanout retention |
| `run-retention-ms` | `604800000` | Terminal ordinary Run retention |
| `completion-retention-ms` | `604800000` | Reserved; current completion Streams use approximate length trimming and do not read this value |
| `tombstone-retention-ms` | `604800000` | Deleted-definition tombstone retention |
| `registry-gc-grace-ms` | `3600000` | Expired-executor GC grace; greater than maximum Fanout wait |
| `max-result-summary-bytes` | `4096` | UTF-8 Handler summary limit |
| `wire.json.default-typing` | `false` | Must remain disabled |
| `sources` | Empty map | Overrides for explicitly referenced source IDs; does not instantiate Schedulers |

`RedisJobProperties` validates relationships among leases, visibility, heartbeats, capacity, Fanout waits, retention,
and parameter sizes before Redis writes or task threads start. Unsafe combinations fail startup.

### Per-source overrides

`nasa.redis.job.sources.<source-id>.<property>` overrides explicitly present keys only; unspecified values retain root
configuration rather than being replaced by type defaults.

```yaml
nasa:
  redis:
    job:
      enabled: true
      namespace: settle
      lease-ms: 30000
      executor-capacity: 128
      sources:
        match:
          namespace: match-settle     # 只改这两项
          executor-capacity: 32       # lease-ms 等其余属性仍取根级值
```

Overrides are not required to enable a source. Only an annotation or static source reference creates its Scheduler.
The selected Proxy freezes its source ID for keyspace and context; overrides cannot relabel it.
Per-source keys match registered IDs exactly first, preserving case, hyphens, underscores and dots.
With both `east-1` and `east1` registered, disabling one leaves the other enabled. This also applies to
`orders` and `Orders`. Spring still binds property fields and preserves configuration layer precedence.
Within one layer an exact ID takes priority over an alias.

If only one registered source matches, `userCenter` can also be configured as `user-center` or `USER_CENTER`.
An ambiguous alias blocks only a source that needs the value. When registered IDs differ only by case,
hyphens or underscores, Java queries each original spelling in a lookup-only layer. For example,
`orders` and `Orders` can supply distinct values for `namespace`. If all are absent, lookup continues
in lower layers. Partial coverage or a repeated value in the group leaves ownership ambiguous.
Use exact IDs in a configuration file that preserves their spelling.

Java ignores reserved spellings in ordinary property keys. A call to `scheduler("PRIMARY")` can select the default
source, but disabling it requires `nasa.redis.job.sources.primary.enabled=false` with lowercase `primary`.
Environment variables use uppercase encoding, so `NASA_REDIS_JOB_SOURCES_PRIMARY_ENABLED=false` can disable
the default source when it is the only match.

An underscore in an environment variable can represent a path separator or part of a legacy alias. With both
`east.1` and `east_1` registered, `NASA_REDIS_JOB_SOURCES_EAST_1_ENABLED` blocks each source that needs to read `enabled` from that layer.
Other sources remain independent. Remove that variable and use the exact IDs to disable only `east.1`.

```properties
nasa.redis.job.sources[east.1].enabled=false
nasa.redis.job.sources[east_1].enabled=true
```

Java resolves each field separately in each layer. Multiple aliases can supply the same raw value. If
`user-center.enabled` and `user_center.enabled` refer to the same registered `userCenter` but disagree in one
layer, that source cannot start. Remove the conflict or set `nasa.redis.job.sources.userCenter.enabled`
explicitly in the same layer. Other fields can still be inherited. Property order does not determine the outcome.

Layers have the same precedence whether or not they can list their keys. Suppose a higher-priority source only
supports lookup by name and supplies `nasa.redis.job.sources.ledger.enabled`. Even if `led-ger.enabled` and
`led_ger.enabled` disagree in a lower layer, the higher value takes effect. A value of `true` permits startup
and `false` disables the source. Java checks the lower values only if the higher layer omits that field.
A missing namespace can still come from a lower layer. Startup fails if the effective value cannot be converted
or if a lookup by name cannot distinguish multiple registered sources.

The manager traverses nested `CompositePropertySource` instances in Spring lookup order. A child that only
supports lookup by name can supply `enabled` while a later properties file supplies a missing `namespace`.
Other sources can start independently. If a lookup-only layer returns the same value for the same field of
`east.1` and `east_1`, the IDs also share an environment variable spelling and Java cannot verify ownership.
Explicit namespaces for both IDs in a higher layer prevent the ambiguous lower namespace from being read.
If only one ID is covered, the other still fails to start. Even for intentionally equal values, remove the ambiguous setting and configure
each ID in a properties file that lists its keys. Removing a setting does not migrate existing jobs.

Within each layer, Java queries the registered spelling first and tries the Spring-normalized path only
if the value is missing. Set `nasa.redis.job.sources.ArchiveEast.enabled=false` to disable that source
or `nasa.redis.job.sources[north_1].namespace=finance` to select a job namespace.
Both dotted and bracketed keys preserve the ID. Field spellings such as `executor-capacity`,
`executorCapacity`, and `executor_capacity` must agree on the raw value within a layer.

Set `NASA_REDIS_JOB_SOURCES_LEDGER_EXECUTOR_CAPACITY=17` to give `ledger` an executor capacity of 17.
The compact form `NASA_REDIS_JOB_SOURCES_LEDGER_EXECUTORCAPACITY` has equal priority. Conflicting values
in the effective layer prevent that source from starting. The scheduler matches the entire field suffix,
so `NASA_REDIS_JOB_SOURCES_NORTH_1_EXECUTOR_CAPACITY` can select `north_1` when the ID is unambiguous.
Keep separators in nested paths such as `WIRE_JSON_DEFAULT_TYPING`. This option must remain disabled.
After startup, check the scheduler’s `redis_job_executor_capacity` metric for the registered capacity.

```yaml
nasa:
  redis:
    job:
      sources:
        userCenter:
          namespace: user-center-settle
        east-1:
          enabled: false
        east1:
          namespace: east1-settle
```

## Lifecycle and operations

### Health and shutdown

`health()` reports UP for a running lifecycle with a fresh heartbeat; DRAINING when new claims are closed while granted
Handlers may finish; DEGRADED when running without a fresh heartbeat, including initial startup; DOWN when not running.
Allow at least one heartbeat interval at startup.

Shutdown first commits irreversible closure, drains Registry/admission, awaits pre-start and Handler work, then removes
resources. Ordinary and Fanout callbacks share a pre-start barrier before Redis grants; a late grant enters Handler
accounting before the barrier leaves, so drain cannot observe a false zero.

Concurrent stop/close calls share the first result. If its deadline expires, bounded `stop()` reports a stable failure
while retaining dispatch control, renewers, and DRAINING membership. A sole final-cleanup continuation waits for real
pre-start/Handler completion, then closes ordinary dispatch, Fanout dispatch, monitors, renewers, and Registry.
If continuation startup fails, the stopping thread performs that work.

No second timeout pretends live resources have ended. Closing executors cancels unstarted scans/timeouts/renewals;
running callbacks must actually return before deregistration. SmartLifecycle callbacks and destroy-method `close()`
wait for final cleanup, possibly longer than max-run-duration-ms, and close still returns the first stable failure.
Thread interruption is not proof of completion. Individual close failures do not skip later steps; the earliest failure
retains subsequent suppressed evidence. Unresolved Stream containers, Pub/Sub subscriptions/connections, and Registry
coordinates retry until listeners/executors stop and the member is confirmed absent.

After termination is committed, new start/register/drain/activate reject before writing definitions, wiring Handlers, or
publishing ACTIVE. Existing Redis operations may obtain their outcome but recheck termination before local publication.
Use drain/activate for reversible admission control; full shutdown requires a new context and Scheduler.

Uncertain ordinary authority heartbeats close admission and converge toward DRAINING; after confirmation, explicit
activate can reopen it. Uncertain capability registration/rebuilding/revocation permanently closes the source and
requires reconstruction. Once Redis grants an attempt, failed local submission is completed synchronously by the current
callback, with accounting released only by its execution-finally path.

The manager permanently tracks every constructed Scheduler, including dynamically created sources removed from public
routing after failed startup. It publishes monotonic closure and closes every current source's local admission before
taking a stable snapshot, independently of Scheduler monitors or Redis waits. Sources then drain concurrently, so one
slow source cannot delay another's closure or multiply wait budgets serially.

Manager callbacks and close await all sources' final listeners, executors, renewal, and Registry cleanup before allowing
Spring to destroy their Proxies. The first snapshot, completion signal, and resource failure remain stable even after
public routes are cleared. Caller callback exceptions do not overwrite shared source results.

A running Scheduler without definitions remains DRAINING. Its first dynamic registration must confirm capability and
ACTIVE before opening dispatch. Registration/drain/activate are serialized; pending registration cannot reuse old
permission to reopen after drain returns.

### Administrative entry points

`RedisJobScheduler` provides trigger/triggerJson, pause/resume, pauseNamespace/resumeNamespace, cancel, delete,
resolveConflict, findRun, drain/activate, metrics, and health. Trigger uses request-ID idempotency; conflict resolution
explicitly chooses the local digest. Delete uses a monotonic revision fence and tombstone.

Namespace pause/resume propagates per shard, not atomically across shards. Trigger/start/visibility reconstruction
still recheck local shard gates. Failure may leave some shards changed; retry idempotently with the same actor until
success. No aggregate partially-applied metric is supplied. Pause does not revoke granted attempts or stop already-created Fanout.

### Metrics

`RedisJobMetrics.snapshot()` is backend-independent and can be bridged to Micrometer. Principal metrics include
`redis_job_started_total`, `redis_job_running`, `redis_job_handler_duration_ms`, `redis_job_schedule_lag_ms`,
`redis_job_stale_finish_total`, `redis_job_fanout_received_total`, `redis_job_fanout_shard_started_total`,
`redis_job_fanout_stale_assignment_total`, `redis_job_registry_gc_total`, and `redis_job_tombstone_gc_total`.

Classified metrics append lowercase script-result or terminal-state suffixes: ordinary `redis_job`, `redis_job_fire`,
`redis_job_start`; `redis_job_dispatch_envelope` for SOURCE_MISMATCH; Fanout accept/start for SOURCE_MISMATCH,
PROTOCOL_UNSUPPORTED, CONTRACT_MISMATCH, and start IDENTITY_MISMATCH; Fanout finish/shard for refusal and terminal states.

`redis_job_fanout_root` counts source-mismatch observations, not unique foreign roots: repeated scans increment it.
Warnings are throttled to 60 seconds and may name only one Fanout ID; durable root source fields provide the full inventory.

Alert on sustained DEGRADED, schedule lag, stale finishes/assignments, DEAD, FAILED, PARTIAL_FAILED, and Registry GC.
Any increase in SOURCE_MISMATCH or CONTRACT_MISMATCH warrants attention. Persisted shard rejection fields remain
independent of errorType; foreign ordinary Runs preserve `observedSource` and `observedDefinitionSource`.

Capacity pressure is observed through durable shard fields, without a dedicated aggregate metric. Persistent
capacityDeferredAt means the target responds but lacks a slot; a full route burst plus capacityRouteBlockedAt identifies
cooldown. CapacityRouteTotal counts lifetime moves and must not be conflated with missing-node evidence.

### Deletion and outstanding work

`delete(jobName, revision)` is O(1): write DELETED, permanent `deletedRevision`, tombstone deadline, remove Schedule,
and mark the shard `reaping`. Start/finish/lease gates and bounded background work terminate outstanding Runs.

Reaping scans waitq, visible, leases, and waiting even after the last local definition disappears. Shared indexes use
persisted ZSCAN cursors across rounds so unrelated jobs cannot permanently hide work. Only a complete untruncated cycle
without unresolved work establishes zero. Total terminations obey scan-batch-size regardless of ZSCAN COUNT hints.
Recreated higher revisions start fresh deletion scans.

All retry/capacity-deferral/serial handoff paths recheck the fence before adding index work. A late Dispatch whose Run is
already terminal only ACKs its current PEL item in capacity deferral; it neither rewrites the Run nor deletes the Stream body.

| Outstanding state | Resolution |
| --- | --- |
| QUEUED / RETRY_WAIT | Start/promote/defer or reaping yields CANCELLED/JOB_DELETED, Completion, and retention |
| BLOCKED | Serial release checks the fence, processes at most 100 heads atomically, and leaves the rest to reaping |
| RUNNING, live lease | Let the current attempt finish; retain reaping. A failed retry terminates as deleted instead of starting again |
| RUNNING, expired lease | Revoke old authority and record CANCELLED/JOB_DELETED with LEASE_EXPIRED attribution |
| RUNNING before Fanout intent | Prepare refuses authority transfer after deletion; ordinary completion retains responsibility |
| FANOUT_CREATING / WAITING_CHILDREN | Allow granted shard work until its deadline; then close bucket authority across slots and reconcile root. Preserve an actual bucket result; missing/deletion-cancelled buckets yield CANCELLED/JOB_DELETED |

Remove reaping only when all four indexes are proven empty within the fence and no scan was truncated. Waiting Fanout
remains indexed until bucket closure and root reconciliation, so tombstone cleanup cannot remove a live fence.
Lua does not directly terminate a root with Fanout ID across different slots. CANCELLING buckets recover expired shard
leases through cancellation-specific logic independent of surviving Worker definitions, without creating replacement attempts.

The deletion revision fence is permanent. Runs with revision at or below it never regain authority after a higher-revision
definition is registered; registration does not overwrite the fence. Serial handoff terminates old heads and wakes the
first valid new-revision head, retaining reaping when bounded work remains. Deleted fixed-delay Runs do not reschedule.

Only FANOUT_ONLY Handler definitions own capability-index references. Ordinary definitions sharing a worker name do not.
Deleting a Worker removes local Handler, coordinator contract, and Registry capability when its shared FANOUT_ONLY
reference count reaches zero. New snapshots exclude it; already-granted shards may finish. Use pause/resume for
reversibility. Reaping increments `redis_job_deleted_reap_total`.

## Retention and cleanup

Nonterminal Runs have no TTL. Terminal Runs receive run-retention-ms. Completion events, tombstones, expired executors,
and Fanout use their retention and bounded GC rules.

Fanout cleanup first confirms ordinary-root reconciliation, then deletes shards/inbox in batches, then root/indexes.
Seq, executionKey, receipts, assignment, owner, token, and result summary disappear with the shard Hash.
Deleting Redis evidence ends the framework idempotency window; retain IDs in application storage for longer guarantees.
