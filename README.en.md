# nasa-redis

[中文](README.md) | [English](README.en.md)

> This is an independent open-source project with no affiliation, sponsorship, endorsement, or official-project relationship
> with the United States National Aeronautics and Space Administration. See [NOTICE](NOTICE).

Redis infrastructure for **JDK 21 or later**. Its central capability is decentralized distributed scheduling on Redis Cluster:
`@RedisJob` declares Cron, fixed-rate, fixed-delay, or manual jobs. Durable Runs, leases, fencing tokens, Stream dispatch,
and `XAUTOCLAIM` support recovery. A root job can freeze a snapshot of nodes that actually provide a compatible Worker,
partition input one-to-one across those members, and manage Fanout receipts, redelivery, reassignment, cancellation, and aggregation.

**Java, Go and Rust can schedule RedisJob work together.** Go can execute a job submitted from Java, and Rust can take over after lease expiry. Each source has its own jobs and execution budget. All three clients can also share nonce receipts. See [setup, calls and Fanout boundaries](REDIS-JOB-INTEROP.en.md).

[RedisPartition](REDIS-PARTITION.en.md) routes stable business keys to fixed Redis Stream partitions. Exclusive locks,
Redis-time membership, notification-driven and periodic rebalancing, `XAUTOCLAIM`, and acknowledgment fencing grant
one valid consumer owner per partition. Redis batches become per-message local Partition Tasks using `partitionKey`;
only a Task's actual Future completion allows atomic holder-fenced acknowledgment. Record authority coordinates normal
reads, PEL recovery, exact retries, and acknowledgment obligations. Pending ACKs retry acknowledgment without rerunning
successful business callbacks; late recovered bodies require another PEL check. Takeover remains at-least-once and needs business idempotency.

Consumption modes are `PROXY` for ordinary Streams and `PARTITION` for owned physical partitions. PARTITION supports
`source` (default), `group`, and `stream` execution domains. The latter two assign independent Runners, fixed count
shares, and commit/retry drivers to logical groups or physical Streams. Different keys can progress independently while
shared infrastructure is available; a local executor failure closes only its domain's new admission. Same-plan, same-key
work remains serial across domains. Redis, CPU, connections, and global shutdown remain shared; count quotas are not memory
or external-service isolation.

Other facilities include the `RedisProxy` command facade, nonce-idempotent counters for balances and quotas, lightweight
distributed locks, a RediSearch DSL, explicit Pipeline batches, Snowflake IDs, and cluster cache invalidation.
Counters change a logical value at most once per business nonce within the configured window, seven days by default.

```xml
<dependency>
    <groupId>io.github.nasa-runtime</groupId>
    <artifactId>nasa-redis</artifactId>
    <version>2.0.4</version>
</dependency>
```

Building and running require JDK 21 or later; builds require Maven 3.6.3+. The Maven JDK range `[21,)` has no upper bound.
`release=21` retains Java 21 API and bytecode compatibility when using a newer JDK.
Source builds also require Lombok to support the selected JDK compiler. The build uses Lombok `1.18.42`; JDK 21 or 25 can be used to build it.
Stream takeover needs Redis 6.2+ for `XAUTOCLAIM`. RedisJob's default Sharded Pub/Sub needs Redis 7+; `BROADCAST`
supports Redis 6.2 but requires assessing ordinary Pub/Sub amplification on the Cluster bus.

## RedisJob and counters across Java, Rust and Go

In Spring enable `@EnableRedis`, `@EnableRedisJob` and `nasa.redis.job.enabled=true`. Set the job's `qualifier = "primary"` and `nasa.redis.job.namespace=billing`. Get the scheduler from `RedisJobSchedulers.scheduler("primary")`, then call `scheduler.findRun("wallet-sweep", runId)` to inspect execution. Spring owns shutdown.

Use the same Redis source `primary`, namespace `billing`, manual job `wallet-sweep` and JSON schema `wallet-sweep`. Retry request `settle-42` with its original payload to recover the same Run ID while the record exists.

| Client | Submit the request | Decrement a Hash field by zero |
| --- | --- | --- |
| Java | `scheduler.triggerJson("wallet-sweep", "settle-42", params)` | `proxy.hDecrByIdempotent(key, field, 0L, nonce)` |
| Rust | `control.trigger(&definition, "settle-42", &payload).await?` | `client.h_decr_by_idempotent(key, field, 0, nonce).await?` |
| Go | `profile.ManualFire(ctx, definition, "settle-42", payload)` | `counter.HDecrBy(ctx, key, field, nonce, 0)` |

For shared counters, use the Java-compatible profile and the same layout marker (`redisProxy` for `primary`). A retry returns the original value. Keep Fanout cancellation and cleanup under one compatible coordinator implementation per source and namespace. See [setup, handlers, permissions and failure outcomes](REDIS-JOB-INTEROP.en.md).

## Core value and architecture

Redis Cluster scripts, server time, Streams, Pub/Sub, and stable namespaces form an in-application control plane.
Applications obtain explicit execution authority and recoverable work without deploying an independent scheduler or
partition coordinator. The runtime manages Redis authority and state ordering; applications determine capacity, external
transaction boundaries, and business idempotency.

```text
Spring application
|- @EnableRedis ----> RedisProxy: commands, Pipeline, Search, nonce counters, locks
|- @EnableRedisJob -> Scheduler per qualifier: definitions / Runs / leases -> Dispatch Stream -> attempt fencing
|- RedisPartition -> physical partitions / exclusive owner -> scope-bound domain -> keyed Task -> Future -> fenced ACK

Redis Cluster
|- Redis TIME: lease, heartbeat, and expiry authority
|- Same-slot Lua: recheck authority and atomically publish durable state
|- Streams and PEL: at-least-once delivery, retries, and takeover
|- Pub/Sub: wakeups only; durable indexes and periodic scans recover lost notifications
```

Durable state commits before notifications. Authority is checked again before control-plane effects: stale Job attempts
cannot renew or finish, and stale partition owners cannot acknowledge a new epoch. Unknown Redis outcomes, role changes,
or incompatible configuration close the affected entry point until authority converges. External database, payment, or
messaging effects still require stable business keys and at-least-once duplicate handling.

There are no cross-slot transactions, external exactly-once effects, automatic capacity proofs, inferred consumption modes,
or online migration of old key layouts. Monitor Job Run/lease/Fanout state and partition epochs, PEL, takeover, and backlog.
See the [Job guide](REDIS-JOB.en.md) and [Partition guide](REDIS-PARTITION.en.md).

`@EnableRedis` supplies infrastructure; Jobs additionally require `@EnableRedisJob` and `nasa.redis.job.enabled=true`.
Every job annotation must name a `qualifier`. Programmatic callers use `RedisJobSchedulers.scheduler(sourceId)`.
Unreferenced sources create no Scheduler, scanning threads, subscriptions, or executor registrations. Unknown sources never fall back to `primary`.

## Migrating old key layouts

The current Job layout includes source ID in hash tags, stable `runId`, Fanout `executionKey`, and public constructors.
An older layout without source IDs is a separate control plane, even with the same namespace; the runtime neither reads
nor adopts its definitions, Runs, Streams, leases, or Fanout. There is no online migration.

Enable Jobs explicitly, declare every annotation's `qualifier`, and select the source through the static manager.
There is no default `RedisJobScheduler` Bean or root qualifier property that can relabel a Scheduler.

Pause new triggers on all old nodes, await terminal ordinary Runs and Fanout, stop every old node, confirm scanning has
ceased, then start the current layout and register definitions again. The layouts produce different stable IDs. Deduplicate
late events by layout-independent business keys such as order or settlement IDs. Archive or migrate historical records
offline; do not let both layouts execute the same business effects concurrently.

## Required Spring setting: Bean definition overriding

`@EnableRedis` installs `redisTemplate`, which Spring Boot's `RedisAutoConfiguration` also defines. Registration order can
prevent Boot's `@ConditionalOnMissingBean` from taking effect; startup fails unless overriding is enabled:

```text
The bean 'redisTemplate', defined in NasaLettuceConfig, could not be registered.
A bean with that name has already been defined ... and overriding is disabled.
```

```yaml
spring:
  main:
    allow-bean-definition-overriding: true
```

This is required. The setting affects the whole application: later Bean definitions replace earlier ones, so verify that
other components do not depend on duplicate-name rejection as a safeguard.

## Core capabilities

### RedisJob: decentralized scheduling, execution fencing, and Fanout

No application leader or database scheduling center is required. Multiple instances may scan the fixed shards holding
their registered jobs. Same-slot Lua rechecks trigger, claim, completion, and recovery; repeated scans resolve to one durable
Run rather than a second valid execution authority.

```text
Job definition -> shard Schedule ZSET -> Lua CAS creates Run -> Worker Dispatch Stream
 -> STARTED / ADOPTED + attemptToken + lease -> Handler -> retry or terminal state
                                                 |
                           expired lease / PEL takeover -> recovery

Root context.fanout(worker) -> compatible membership snapshot -> one shard per member
 -> durable envelope -> targeted Pub/Sub / receipt -> shard execution -> aggregate root result
```

- Redis `TIME`, Lua CAS, and hash tags coordinate repeated scans without a scheduling leader.
- Every attempt has a monotonic `attemptToken`; stale renewal and completion are rejected.
- `SERIAL_QUEUE` is the default cluster-wide policy per job identity. Fixed-rate Runs can queue durably while one attempt runs.
- Streams, visibility and lease indexes, and `XAUTOCLAIM` support at-least-once recovery; Handlers must be idempotent.
- Definitions persist revision and canonical digest. Equal revisions with different content conflict instead of following startup order.
- Heartbeats freeze request ID, state, in-flight count, and last confirmed `heartbeatRevision`. Lost responses replay the
  same payload; state transitions wait for the old outcome before using a new ID. Counts are sampled next period.
  Expired records cannot renew merely because GC has not removed them.
- Startup and `activate()` open ordinary and Fanout dispatch only after confirmed `ACTIVE`. An uncertain heartbeat or
  opening step closes both and targets `DRAINING`; later heartbeats do not automatically reopen admission.
- Once Redis returns `STARTED` or `ADOPTED`, local submission rejection or `Error` makes the current callback own completion.
  Only the executing path's `finally` releases in-flight, capacity, and deduplication accounting.
- Uncertain capability registration, rebuilding after expiry, or revocation permanently closes that source and starts full
  Registry removal. Rebuild the runtime rather than serving from potentially incomplete `ACTIVE` registration.
- Fanout selects only nodes with matching Worker, `contractRevision`, `schemaId`, and codec, regardless of runtime language.
- `executionKey` survives redelivery, retry, and reassignment. Every assignment rebuild advances `assignmentEpoch`,
  including recovery on the same stable node with new startup or heartbeat evidence.
- Job JSON uses a dedicated Jackson mapper with Default Typing disabled and rejects `@class` and `@type`.

#### Components and atomic boundaries

| Component | Responsibility |
| --- | --- |
| `@EnableRedisJob` / `RedisJobInfrastructureConfiguration` | Configuration, hints, sole manager, annotation registrar; no source Scheduler by itself |
| `RedisJobAnnotationRegistrar` | Validate local signatures, generic types, identity, and sources after singleton initialization, then register |
| `RedisJobSchedulers` | Lazily create isolated referenced sources and coordinate start/stop/close; drain/activate are per Scheduler |
| `RedisJobScheduler` | Registration, triggers, control, queries, health, and bounded index scans |
| `RedisJobRepository` and Lua | Definition, Run, serial slot, lease, wait queue, and terminal state within one schedule slot |
| `RedisJobDispatcher` | Consume Dispatch, acquire token/lease before Handler submission, then finish or retry |
| `RedisJobExecutorRegistry` | Node identity, heartbeats, capabilities, immutable layout, and compatible membership |
| `RedisJobFanoutCoordinator` | Transfer root completion authority, create/commit shards, then establish delivery |
| `RedisJobFanoutDispatcher` | Targeted subscriptions, authoritative shard reads, durable receipt, and execution |
| `RedisJobFanoutMonitor` | Receipt/ready/lease/root/GC recovery, capacity routing, reassignment, aggregation, and cleanup |
| `RedisJobLeaseRenewer` | Batched ordinary/shard renewal with conservative local deadlines |

The schedule slot holds definitions, Runs, Dispatch, visibility, leases, serial queues, and cleanup state. The registry slot
holds layout, membership, and capabilities. A Fanout bucket holds root, shards, envelopes, and recovery indexes.
Lua is atomic only within one hash tag; stable IDs, durable intents, and idempotent results connect domains.

Ordinary execution is candidate scan → create Run and Dispatch/visible state → start Lua claims token/lease/serial slot →
Handler → finish Lua. Stream messages are repeatable locators; the Run is authoritative.

Fanout first persists a deterministic intent and `FANOUT_CREATING` in the schedule slot, transferring root completion
authority away from the ordinary Handler. It then creates the bucket root, bounded shard batches, and commit. The schedule
root becomes `WAITING_CHILDREN` before inbox envelopes, receipt deadlines, and notifications are published. A deletion
fence that prevents this transition after bucket commit moves the bucket to `CANCELLING`. Aggregate the bucket before
reconciling the ordinary root; cleanup follows retention.

Java Workers subscribe to targeted Pub/Sub rather than polling Fanout inbox with `XREADGROUP`. They re-read durable shards
using `fanoutId/seq/assignmentEpoch`. Receipt/ready scans recover lost notifications. Stable inbox IDs support acceptance,
atomic old-assignment withdrawal, and terminal cleanup.

#### Spring integration

```java
@SpringBootApplication
@EnableRedis
@EnableRedisJob
public class Application {
}
```

```yaml
spring:
  application:
    name: settlement-service
  main:
    allow-bean-definition-overriding: true

nasa:
  redis:
    properties:
      primary:
        mode: cluster
        password: ${REDIS_PASSWORD}
        cluster:
          nodes:
            - redis-0:6379
            - redis-1:6379
            - redis-2:6379
    job:
      enabled: true
      namespace: settlement-service
      application-name: ${spring.application.name}
      instance-identity: ${HOSTNAME:}
      shard-count: 64
      fanout-bucket-count: 32
      pubsub-mode: SHARDED
      wire:
        json:
          default-typing: false
```

`namespace`, `shard-count`, and `fanout-bucket-count` define durable routing and cannot be changed in place after data exists.
`instance-identity` should survive logical-node restarts; an empty value falls back to hostname, whose stability must be checked.

The manager creates only referenced sources and owns their lifecycle. A JVM permits one active manager; concurrent
application contexts are rejected. Closing the context invalidates static access, and old Scheduler references cannot be
reused across contexts. `drain()`/`activate()` affect one Scheduler rather than broadcasting to all sources.

Shutdown is irreversible. New `start/register/drain/activate` calls reject before persistence, wiring, or ACTIVE publication;
in-flight control calls recheck termination after their Redis result. Ordinary and Fanout pre-start callbacks share a barrier,
and a late granted attempt enters Handler accounting before drain can observe zero.

If the first bounded wait expires, `stop()` publishes a stable failure while retaining dispatch control, renewers, and
`DRAINING` membership. One final-cleanup continuation waits for actual pre-start/Handler completion, then closes ordinary
dispatch, Fanout dispatch, monitors, renewal, and Registry membership. If it cannot start, the stopping thread owns cleanup.
There is no second deadline that declares live resources finished. Queued schedules are cancelled; running callbacks must
actually exit. Consequently lifecycle callbacks and `close()` can outlast `max-run-duration-ms` and still return the original
failure. Resource closure failures do not skip remaining cleanup; pending listener/connection/Registry coordinates keep retrying.

The manager closes all local admission before taking its stable source snapshot, without waiting for a Scheduler monitor
or Redis. It then drains sources concurrently, including dynamically created sources whose startup failed. A slow source
cannot keep others open. Final callbacks wait for every source's actual resource completion, preventing Spring from
destroying Redis dependencies too early. Repeated shutdown observes the same completion signal and resource result even
after public source routes are cleared. Full details are in [lifecycle and operations](REDIS-JOB.en.md#lifecycle-and-operations).

Annotated methods accept `RedisJobContext` and at most one business parameter, returning `void` or `RedisJobResult`.
This example partitions collected wallets across nodes with the matching Worker capability:

```java
@Component
public class WalletSweepJobs {

    /**
     * 业务作用：收集待清扫钱包并向兼容 Worker 派发分片。
     * 参数说明: context 为当前 Run 的执行权与 Fanout 入口。
     * 返回: Fanout 派发结果，成功后根任务等待分片聚合。
     */
    @RedisJob(
            name = "contract-wallet-sweep",
            qualifier = "primary",
            cron = "0/30 * * * * *",
            zone = "UTC",
            concurrency = RedisJobConcurrency.SERIAL_QUEUE,
            misfire = RedisJobMisfire.FIRE_ONCE_NOW,
            timeoutMs = 120_000L,
            fanoutReceiptTimeoutMs = 2_000L,
            fanoutReceiptMaxRetries = 3,
            fanoutFailurePolicy = RedisJobFanoutFailurePolicy.REASSIGN_ON_FAILURE
    )
    public RedisJobResult sweep(RedisJobContext context) {
        List<String> wallets = loadWallets();
        return context.fanout("contract-wallet-sweep-worker")
                .partition(wallets, RedisJobPartitioners.balanced())
                .dispatch();
    }

    /**
     * 业务作用：在当前分片执行权下处理钱包集合。
     * 参数说明: context 为当前分片上下文；wallets 为该分片的钱包列表。
     * 返回: 处理完成时返回成功；取消、失权或业务异常由运行时收敛。
     */
    @RedisJob(
            name = "contract-wallet-sweep-worker",
            qualifier = "primary",
            trigger = RedisJobTrigger.FANOUT_ONLY,
            schema = "contract-wallet-sweep-shard",
            codecs = RedisJobWireCodec.JSON,
            timeoutMs = 120_000L
    )
    public RedisJobResult sweepShard(RedisJobContext context, List<String> wallets) {
        RedisJobFanoutContext shard = context.fanoutContext().orElseThrow();
        context.checkpoint();
        sweepWallets(wallets, shard.executionKey(), context.attemptToken());
        return RedisJobResult.success();
    }
}
```

`checkpoint()` checks cancellation and local authority at business safe points; it cannot undo external effects.
Use `runId` or `executionKey` as a target-system idempotency key, plus `attemptToken` where the target supports fencing.
A stale business thread may run until its next checkpoint, so external exactly-once execution is not promised.

#### Fixed schedules and serialization

Default `SERIAL_QUEUE` is scoped to `(qualifier, namespace, jobName)` across instances and Cluster nodes. A later fixed-rate
Run becomes `BLOCKED` while the earlier attempt occupies the Redis serial slot. Releasing that slot wakes the queue head.
`max-serial-backlog` bounds the queue; `serial-overflow-policy` skips oldest or newest overflow.

Use `fixedDelayMs` to wait after terminal completion, `DISCARD_IF_RUNNING` to skip overlapping ticks, or explicit `PARALLEL`
for concurrent same-name Runs. Default `timeoutMs` is 120 seconds. Cancellation is cooperative at the lesser of that value
and `max-run-duration-ms`; the serial slot is not forcibly released before the Handler returns.

#### Fanout failure policies

| Policy | Unavailable target | Root outcome |
| --- | --- | --- |
| `REASSIGN_ON_FAILURE` | Advance assignment epoch and choose another compatible node | Success only if all shards succeed |
| `STRICT_SNAPSHOT` | Keep frozen targets; recover until completion, cancellation, or root timeout | Timeout makes the outer Run `FAILED` |
| `BEST_EFFORT` | Mark unavailable shards `SKIPPED` and continue others | Bucket `PARTIAL_FAILED`; outer Run `FAILED` with that `resultCode` |

Acceptance is durable before a Pub/Sub receipt. Defaults are `fanoutReceiptTimeoutMs=2000` and
`fanoutReceiptMaxRetries=3` additional notifications. Every timeout checks durable acceptance first. Shard identity,
assignment, attempts, and results remain until `fanout-retention-ms` cleanup.

A target that acknowledged but lacks a local slot is capacity pressure, not missing-node evidence. It neither becomes
`SKIPPED` nor consumes failure `assignmentCount` merely for waiting. If ordinary ready wakeups exhaust before an explicit
capacity marker exists, the monitor first checks compatible membership: a live target follows capacity handling, an
unreadable snapshot waits, and a confirmed missing target follows failure policy. After `fanout-capacity-wait-ms`,
non-strict policies may route to another compatible node using separate bounded burst/cooldown budgets.
With no candidate or during cooldown, retain the assignment; `STRICT_SNAPSHOT` always retains it.

#### Manual triggers, control, and observation

```java
RedisJobScheduler scheduler = RedisJobSchedulers.scheduler("primary");
String runId = scheduler.triggerJson("contract-wallet-sweep", requestId, parameter);
RedisJobRun run = scheduler.findRun("contract-wallet-sweep", runId).orElseThrow();

scheduler.pause("contract-wallet-sweep");
scheduler.resume("contract-wallet-sweep");
scheduler.cancel("contract-wallet-sweep", runId);

RedisJobHealth health = scheduler.health();
Map<String, Long> metrics = scheduler.metrics().snapshot();
```

`requestId` is the manual-trigger idempotency key. Pause prevents triggers and not-yet-started backlog but does not revoke
an acquired attempt. Cancellation is cooperative. Startup may briefly report `DEGRADED` before the first heartbeat;
allow at least one `heartbeat-ms` period and distinguish `DRAINING` from `DOWN`.
A Scheduler without definitions remains `DRAINING` until its first dynamic registration and ACTIVE confirmation.
Registration, drain, and activation share lifecycle ordering, so pending registration cannot reopen admission after drain returns.

#### Multiple sources

Every annotation must declare `qualifier`. Each source owns its Scheduler, Registry, pools, Fanout, and health.
Keys, `runId`, `executionKey`, and envelope source declarations include the language-independent ID (`primary`, `match`,
without a Spring Bean suffix). Missing sources fail startup instead of falling back. `nasa.redis.job.sources.<id>.*` only
overrides parameters; it does not instantiate an unreferenced source. See [RedisJob](REDIS-JOB.en.md) for identity,
source revalidation, layout gates, full configuration, and operations.

Use canonical IDs in properties. For example, `nasa.redis.job.sources.primary.enabled=false` disables the default
source. Java ignores the reserved spelling `PRIMARY` in property keys. A conflict or ambiguous variable blocks a
scheduler only when it affects a field that the scheduler uses. A lookup-only source can supply different
namespaces for `orders` and `Orders`. To set the same value for both, list each original key in a properties file.
Spring resolves each field independently. A higher-priority source that only supports lookup by name
can still override conflicting values for that field in a lower layer.
Nested `CompositePropertySource` instances preserve child order and can combine lookup-only sources with ordinary properties files.
Lookups preserve the registered spelling, including the case in `ArchiveEast` and the underscore in `north_1`.
Use the same ID and namespace in all three clients to access the same jobs.

### RedisProxy nonce-idempotent counters

Ordinary increment/decrement commands apply on every receipt, leaving uncertain retries ambiguous. The `Idempotent`
entry points atomically combine the counter mutation and nonce evidence in Lua. Replays within the window return the
first resulting value normally instead of treating duplicates as exceptions.

A first `hDecrByIdempotent` call with a zero delta records a receipt in either ledger layout. It creates a missing
field with value `0` and preserves an existing integer. Retrying with the same nonce within the window returns
that first result even if the retry requests an increase of 12.

```java
long balance = redisProxy.hDecrByIdempotent(
        "wallet:{1001}",
        "available:USDT",
        2500L,
        "settle:SPOT:order-9001:fill-31:quote-settlement"
);

double score = redisProxy.zIncrByIdempotent(
        "risk-score:{1001}", accountId, 1.25,
        "risk-event:event-721"
);
```

String APIs are `incrementIdempotent`/`decrementIdempotent`; Hash APIs are `hIncrByIdempotent`/`hDecrByIdempotent`;
ZSet uses `zIncrByIdempotent`. Direction and delta are excluded from identity, so a changed retry still returns the original
result. ZSet members use the current `valueSerializer`, matching ordinary `zIncrBy` member bytes.

```yaml
nasa:
  redis-proxy:
    idempotent-counter:
      ledger-key-prefix: rpidem
      nonce-ttl-ms: 604800000       # 7 天
      ttl-mode: AUTO
      bucket-span-ms: 86400000      # 整桶回收时每桶 1 天
      ledger-shards: 256
```

`AUTO` checks every Redis master. If all support `HPEXPIRE`, it uses per-Hash-field TTL; otherwise it uses a fixed ring of
Hash buckets with whole-key `PEXPIRE`. Resolved mode, TTL, bucket span, and shard count form a shared layout marker that
all nodes must obey and cannot change during operation. Target and ledger are Lua `KEYS`; a canonical hash tag based on
the target's real CRC16 slot is rechecked both locally and by Redis Cluster. A ring bucket advances only with forward Redis
time; rollback preserves still-protected evidence in a newer generation.

Cross-language identity must match byte-for-byte. `target-digest` is lowercase SHA-256 hex of serialized target-key bytes.
The evidence field hashes structure type, field/member, and UTF-8 nonce, each with a four-byte big-endian length prefix;
types are String `0x01`, Hash `0x02`, ZSet `0x03`, and the resulting SHA-256 is raw bytes. Canonical slot tokens enumerate
`s` plus increasing base36 values from zero, choosing the first CRC16 match for each slot. Ledger sharding hashes type
and field/member with the same length-prefix rule, then masks the first four-byte big-endian integer with `ledger-shards - 1`.
Direction and delta never enter the evidence digest.

Nonces must remain stable across retries. A missing, empty or Unicode whitespace-only nonce is rejected. Leading and
trailing spaces in a valid nonce are part of its identity. Random regeneration defeats deduplication, and replay after expiry applies again.
The default seven-day window does not enforce nonnegative balances or replace durable financial ledgers, uniqueness,
or Redis durability. Native type/value/NaN/int64 errors do not register a nonce; after correcting the target, the same
nonce may retry. `RedisIdempotentCounterException.getCode()` provides structured reasons.

`idempotentCounterMetrics()` exposes applied, duplicate, rejection reasons, unconfirmed TTL, and capability-probe failure
counts. `snapshot()` includes `redis_idempotent_counter_resolved_ttl_mode` and
`redis_idempotent_counter_layout_marker` for observing the resolved shared configuration; hosts may bridge metrics by qualifier.

The target and sidecar form one consistency unit. During the evidence window, do not bypass the application with DEL,
SET, or field overwrites: a replay would still return the recorded original result. Emergency correction requires stopping
writes and historical redelivery, rebuilding both target and evidence from durable business facts, and preventing old
events from reappearing. Deleting evidence alone reauthorizes old nonces. There is no online administrative bypass.

### Distributed locks with Lettuce and Lua

Use the `DistributedLock` Bean installed by `@EnableRedis` or `LettuceDistributedLock.load(redisProxy)`:

```java
// 推荐：加解锁成对由框架保证
distributedLock.lockAndUnlock("order:1001", () -> {
    // 临界区
});

// 抢不到锁就走降级分支
String r = distributedLock.tryLockAndUnlock("order:1001", () -> doWork(), "skipped");

// 需要自己控制时用 getLock，必须 try/finally 配对
Lock lock = distributedLock.getLock("order:1001");
lock.lock();
try {
    // 临界区
} finally {
    lock.unlock();
}
```

`getLock` returns a stable `Lock` bound permanently to its source and key. Reuse it after complete unlock, or let threads
compete under standard Lock semantics. Reentrant acquisition requires matching releases by the same thread.
Nonowners receive `IllegalMonitorStateException` without stopping the real owner's watchdog. The lock is not `AutoCloseable`.

Acquisition, release, and renewal each use atomic Lua. A Redis Hash stores holder → reentrancy count. Holders combine JVM
instance and thread IDs. A TimingWheel watchdog renews TTL. Waiting threads share release-channel subscriptions and retry
on notification, with remaining TTL bounding waits if notifications disappear. Watchdog names include source, lock-entry
session, full key, public handle, and holder so same-name locks in different sources do not collide.

### Selecting a Stream consumption mode

| Mode | Source and execution | Boundary |
| --- | --- | --- |
| `PROXY` (default) | Ordinary Stream consumer group; Single/Batch listeners | Ordinary concurrency and ACK/NOACK; no RedisPartition Runner |
| `PARTITION` | Partition publishing into physical Streams; owned consumption and keyed Single Tasks | Takeover, local key serialization, holder-fenced ACK after success |

One RedisProxy can register separate listeners of both modes. Each listener chooses one entry path and its matching
publisher. There is no cross-path order or ACK coordination; `executor.scope` affects PARTITION only.
`BOTH` and its dedicated settings are unsupported. Drain old Streams, PEL, and in-flight responsibilities before switching;
see [mode migration](REDIS-PARTITION.en.md#migrating-consumption-modes).

### Partitioned Streams: exclusive claims, keyed work, and takeover

Use `io.github.nasaruntime.redis.cache.redis.partition.RedisPartition` and `RedisPartitionProperties` under
`nasa.redis.properties.<qualifier>.stream.partition`. Update imports, reflection names, and native-image configuration
to these packages and recompile references; the Spring keys remain unchanged.

Stable keys map to N Streams with one distributed lock each. The owner first recovers sufficiently idle PEL through
`XAUTOCLAIM`, then reads new data using `XREADGROUP`. Recovery rechecks the holder and successful processing uses an
atomic holder-check + XACK Lua script. Same-plan, same-effective-hash local Tasks are ordered; other execution slots may run in parallel.

```yaml
nasa:
  redis:
    properties:
      primary:
        stream:
          partition:
            enabled: true
            groups:
              settlement:
                count: 64
                topics: [contract:settlement, spot:settlement]
                batch-size: 200
```

Other settings may use defaults; isolated groups require `count`. Without isolated groups, `groups` can be omitted.
Physical keys require Spring UTF-8 `StringRedisSerializer`, including custom constructor/fallback templates.
An incompatible serializer rejects partition activation before contract or Stream writes.

A `RedisEventSingleListener` declares PARTITION and derives a stable per-message key. Redis remains batched; one callback
is the business boundary. Its Task Future does not wait for separately launched asynchronous work, so `onEvent` must
return only after business processing finishes. Registration collects declarations; `startAllGroups()` freezes the topology,
starts domains, rechecks remote routing, and opens reads. Automatic assembly freezes mode and qualifier decisions by Bean
identity on its first pass. Shutdown notifies all sources before draining Tasks, commits, and recovery, then stops each
Runner before its wheel. Running recovery and ACK/PEL I/O keep registration and capacity until actual cleanup.
Proxy initialization creates declared Streams and groups; application code need not explicitly call `init/isolate`.

```java
import com.fasterxml.jackson.core.type.TypeReference;
import io.github.nasaruntime.redis.cache.redis.ConsumeMode;
import io.github.nasaruntime.redis.cache.redis.RedisEventSingleListener;
import org.springframework.stereotype.Component;

@Component
public class SettlementListener implements RedisEventSingleListener<Order> {
    /** 业务作用：声明结算事件来源。参数说明: 无。返回: 由结算分区组承载的 topic。 */
    @Override public String[] topics() { return new String[]{"contract:settlement"}; }
    /** 业务作用：选择开仓事件。参数说明: 无。返回: 当前计划处理的 event。 */
    @Override public String event()    { return "open-position"; }
    /** 业务作用：使用持权物理分区消费。参数说明: 无。返回: PARTITION 模式。 */
    @Override public ConsumeMode mode(){ return ConsumeMode.PARTITION; }
    /** 业务作用：声明订单解码类型。参数说明: 无。返回: 精确订单类型。 */
    @Override public TypeReference<Order> paramType() { return new TypeReference<>() {}; }
    /** 业务作用：按账户约束本地执行顺序。参数说明: order 为当前订单。返回: 稳定账户键。 */
    @Override public Object partitionKey(Order order) { return order.uid(); }
    /** 业务作用：处理一条订单事件。参数说明: order 为当前订单。返回: 正常返回后可进入确认，异常保留重试。 */
    @Override public void onEvent(Order order) { ... }
}

// 发布：分区数与命名空间不变时，同一个 uid 始终落入同一分区
redisProxy.partition("contract:settlement", "open-position", uid, order);
```

PARTITION rejects Batch listeners at registration. A null local key creates a non-strict Task per record; every `Number`
uses `longValue()`, other objects use a stable `hashCode()`. `autoDelete=true` deletes only bodies actually acknowledged
by this Lua call and affects every consumer group on that Stream.

Membership combines application name, node number, and a per-run UUID. Redis TIME maintains a ZSET per group; holdings
are capped by `ceil(partitions / live nodes)`. Online/release/offline notifications accelerate rebalancing; periodic work
covers loss. An abruptly lost member usually expires after three rebalance periods, but its lock must also expire before takeover.

#### Execution domains and fixed capacities

A partition group isolates Redis routing and lock namespaces. Execution scope controls local Runner, capacity, and commit/retry sharing.
A slow isolated topic still shares local resources under default `source`; choose `group` to allocate separate local shares.

| Scope | Domains/Runners per RedisProxy | Resource boundary |
| --- | --- | --- |
| `source` | One for all PARTITION sources | Shared quotas; explicit Runner allowed |
| `group` | One for the default group and each isolated group | Fixed share and driver per logical group |
| `stream` | Sum of partition counts across the full topology | Fixed share and driver per physical Stream |

```yaml
nasa:
  redis:
    properties:
      primary:
        stream:
          partition:
            executor:
              scope: group
              max-runners: 256
              max-total-partitions: 4096
```

The seven `local-consumer` budgets are source totals: raw records, Tasks, commit attempts, commit records, parallel retries,
unordered retries, and routeBlocked. Group/stream first reserve per-domain minima and distribute remaining capacity in
stable domain order. Commit attempts and parallel retries each need at least one; the other five each cover the domain's
maximum batch. Idle shares are not lent. Configured unsubscribed groups reserve shares but create no unsubscribed claims.
Publisher-only and PROXY-only applications create no consumption Runners.

Startup checks minima, Runner count, and total local slots. `max-total-partitions` counts local Runner slots, not Redis
physical partitions. `-Dnasa.partition.partitions=N` controls those slots, rounded up to a power of two.

Only source scope accepts an explicit listener Runner; later declarations must return null or the same object, without
cross-proxy reuse. Ownership becomes permanent when declarations commit after physical-group and readonly remote checks.
A failed uncommitted declaration removes its candidate/scope if no other declaration depends on them; published ownership survives shutdown.

All domains share `(planId, effectiveHash)` gates. One listener across topics/groups is one plan, so earlier business work,
a failed head, or pending acknowledgment blocks that key across domains; collisions can also serialize different keys.
Each domain has its own Runner, wheel, and commit/retry coordinator, while backend/process resources remain shared.
Topology and quotas freeze at startup and survive reacquisition unchanged. Scope changes require a new runtime and do not migrate Redis protocol state.

#### Execution, recovery, and acknowledgment

```text
Reserve or retain batch capacity -> XREADGROUP / XAUTOCLAIM / exact retry
 -> per-record authority -> existing Task or commit responsibility keeps ownership
 -> historical PEL and actual-holder checks -> complete routing and capacity
 -> Partition Task -> actual Future terminal state
 -> failed-coordinate retry OR CommitAttempt -> atomic holder-fenced ACK
```

The holder, generation, and admission state publish atomically as one immutable value. Authority freezes before Redis reads
and follows coordinates, decoding, routing, Tasks, retries, and commits. Reacquiring the same holder cannot revive old
generation evidence. Expired work cannot execute or ACK through newer authority; it remains in PEL for legitimate recovery.

`min-idle-ms` controls Redis eligibility only; a slow local callback can exceed it without becoming eligible for duplicate
local execution. Recheck historical PEL after acquiring record authority; an absent record does not invoke its old body.
Unknown ACKs use PEL reconciliation and XACK retries without rerunning successful callbacks. Unknown holder/PEL evidence
retains the whole page and recovery capacity, closing new reads for that source.

A failed key blocks its successors; exact coordinates recover the failed head and unexecuted tail while other keys progress.
Unknown routing retains the entire batch. Temporary capacity pressure pauses new reads while existing retries and commits
return capacity; a retained page resumes automatically without restart or a new consumer/holder. Oversized batches,
unsafe recovery retention, explicit stop, or lost authority close the source without evicting unresolved responsibilities.

Shutdown closes reads/submission before waiting for Tasks, Futures, commits, and recovery. Claim drain timeout invalidates
the source generation and leaves PEL to another owner; late Tasks cannot ACK, although external effects still need idempotency.
`stop()` and completion callbacks await actual local resource completion.

#### Capacity and observation

With Micrometer and a host `MeterRegistry`, low-cardinality metrics are registered automatically. Observe
`stream_partition_runtime` readiness, raw/Task/commit/retry use, ACK UNKNOWN, routeBlocked, group PEL size/oldest idle,
holder checks, and ownership convergence. Collection reads cached values without Redis I/O.
`executionDomains()` includes fixed quotas, usage, and health even for zero-traffic domains, labeled by stable topology.

A failed Runner/wheel latches its domain closed to new reads and submissions while retaining in-flight duties. Source
readiness fails overall, but healthy domains can progress subject to shared backend and same-key waits. Failed domains
do not automatically move or reopen. See [RedisPartition](REDIS-PARTITION.en.md) for defaults, metrics, and drain semantics.

### Ordinary Streams and retention

```yaml
nasa:
  redis:
    properties:
      primary:
        stream:
          auto-trim-enabled: false      # 默认关闭；开启后每个应用实例都会发起幂等 XTRIM
          auto-trim-rate: 60000
          data-expire-millis: 3600000
          group:
            order-stream:
              settlement:
                consumers: 2
                auto-acknowledge: false
                batch-size: 100
                poll-timeout: 500
```

`auto-acknowledge: true` means `XREADGROUP NOACK`: records never enter PEL, so a failed callback cannot recover through
pending delivery. This is at-most-once. Use false and `redisProxy.ack(stream, group, ids...)` after success for recovery,
while keeping callbacks idempotent.

Automatic trimming is disabled by default. When enabled, every instance may issue idempotent `XTRIM MINID` without a
leader. `data-expire-millis` must exceed maximum allowed backlog or unprocessed messages can be deleted permanently.
The library does not elect an application-wide sole side-effect owner from expiring heartbeats; that requires target-side fencing.

### RediSearch query DSL

```java
RediSearch rediSearch = RediSearch.load(redisProxy);
rediSearch.ensureIndex(Order.class);          // 幂等，索引不存在才建
rediSearch.save(order);

// 条件之间的「与」在 RsQuery 上组合，不是在 Criteria 上
RsQuery q = RsQuery.query(Criteria.where(Order::getStatus).is(PAID))
        .and(Criteria.where(Order::getAmount).between(100, 1000))
        .sortByDesc("createTime")
        .page(1, 20);         // page 从 1 开始，传 0 抛 IllegalArgumentException

List<Order> list = rediSearch.find(q, Order.class);
long total = rediSearch.count(q, Order.class);
```

Declare `@RsDocument(index = "...", prefix = "...")` and annotate fields with `@RsId`, `@TextField`, `@NumericField`, or `@TagField`.
`Criteria.and`/`Criteria.or` throw immediately: combine conditions with AND on `RsQuery`.
Use `Criteria.in(...)` for single-field alternatives; cross-field OR needs a custom FT.SEARCH string.
`RsQuery.sortBy` supports one field; use `RsAggregation.sortBy` for multiple fields.
`page(int, int)` starts at one, while `page(Pageable)` preserves Spring's zero-based indexing.

Storage supports HASH, JSON, and JSON_ARRAY. An indexed `@JsonIgnore` field is schema-only: searchable but not written to
HASH or assigned during deserialization. Combining it with `@RsId` rejects configuration. Static `@JsonCreator` factories
can participate in deserialization and pooling. Enums consistently use `@JsonValue` (otherwise `name()`) in JSON, HASH,
queries, dynamic keys, and bucket calculation.

### Pipeline batches

```java
Actuator act = LettucePipeline.open(redisProxy, null);
try {
    act.hSetAsync(key, hashKey, value);   // 排入批次，不等结果
    act.hSet(key, otherKey, value2);      // 排入批次，发送该分段时等待响应
} finally {
    act.pipeline();                      // 发送剩余命令并交还批次结果，结束当前线程的批次状态
}
```

`open()` is thread-scoped: commands buffer until finalization, then return to direct execution. Only Proxies assembled by
`@EnableRedis` have the required Pipeline pool; a manually constructed Proxy rejects batching with an explicit reason.
Reaching `pipelineLength` sends one physical segment; `pipeline()` must still finalize remaining work and report accumulated
failures. Non-Async writes wait when their segment is sent, not when initially queued. Async writes without a success
action do not wait for results and report failures through logs. There is no rollback of previously sent commands.

Explicit `LettucePipeline.open(...)` does not depend on `RedisProxy.before()`. OPS-triggered automatic batching does:
`nasa-spring-boot-starter` invokes its initialization sequence, while `@EnableRedis` alone does not enable that path.
Commands use parallel arrays without per-command queue wrappers. Throughput depends on command mix, batch size,
serialization, and connections. Proxy close first closes admission, then waits for accepted commands to send and finish;
late calls fail.

### Other facilities

- `RedisProxy` centralizes commands, serialization, key prefixes, and exception translation.
- `JedisSnowflake`/`JdkSnowflake`: Redis allocates distinct worker IDs; nasa-core provides pure-JDK generation, assembled by `@EnableSnowflake`.
- `RefreshCacheSub` broadcasts local-cache invalidation through Redis Pub/Sub.
- `MybatisCache`/`MybatisJedisCache` provide optional second-level cache adapters; consumers must explicitly depend on `org.mybatis:mybatis`.

## Client selection

| Client | Use |
| --- | --- |
| Spring Data Redis / Lettuce | Ordinary commands and templates |
| Native Lettuce | Locks, Pipeline, partitioned Streams |
| Jedis | Snowflake allocation Lua |
| Redisson | Advanced structures enabled by `@EnableRedisson` |

## Lua scripts

`src/main/resources/lua/` contains Snowflake, Stream cleanup, atomic Hash decrement, and nonce scripts.
`lua/job/` contains scheduling, claims, leases, Fanout, retention, and reconciliation. Scripts ship in the main JAR.
Job scripts use independent connections rather than business Pipelines; all keys in a script share a hash tag.

## Relationship to nasa-core

TimingWheel drives lock renewal; lock internals and Pipeline buffers use ObjectPool. Partition contexts use
RecycleLinkedMap and local Tasks execute through PartitionRunner. Snowflake reuses core's Redis-independent generator.
The POM depends on `io.github.nasa-runtime:nasa-core:1.0.4`; retain dependency convergence and verify API/execution contracts when replacing it.

## Build

```bash
mvn -B -ntp clean verify
```

## Documentation

- [RedisJob architecture and operations](REDIS-JOB.en.md)
- [RedisPartition architecture and operations](REDIS-PARTITION.en.md)
- [Contributing](CONTRIBUTING.en.md)
- [Security](SECURITY.en.md)
- [Public delivery checklist](RELEASE-CHECKLIST.en.md)
- [Project name and independence](NOTICE)

## License

Choose either [Apache License 2.0](LICENSE-APACHE) or [MIT License](LICENSE-MIT), expressed as `Apache-2.0 OR MIT`.
