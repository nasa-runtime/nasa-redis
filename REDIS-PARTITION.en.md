# RedisPartition architecture and operations

[中文](REDIS-PARTITION.md) | [English](REDIS-PARTITION.en.md)

RedisPartition is the partitioned Redis Stream consumer runtime in `nasa-redis`. Stable business keys route to fixed
partitions. A Redis distributed lock grants one valid consumer owner per partition; scale changes, process exit, or lost
authority cause reassignment, with `XAUTOCLAIM` recovering unacknowledged PEL records.

Local execution supports `source` (default), logical `group`, and physical `stream` scope. Group/stream domains have
independent Runners, commit/retry drivers, and fixed count shares. Slow work or a local executor failure does not consume
another domain's share; same-plan, same-key work still serializes across domains, and Redis/connections/process resources remain shared.

The public `RedisPartition` and `RedisPartitionProperties` classes are in
`io.github.nasaruntime.redis.cache.redis.partition`, along with claim, execution, recovery, acknowledgment, and metric code.
Use these package names in imports, reflection, and native-image configuration and recompile affected applications.
Spring configuration is `nasa.redis.properties.<qualifier>.stream.partition`. Redis 6.2+ is required for `XAUTOCLAIM`.

Applications supply YAML, a `RedisEventSingleListener`, and a stable `partitionKey(data)`. The runtime manages Streams,
consumer groups, membership, locks, rebalance, local scheduling, acknowledgment checks, and drain.
Redis batches are transport units; each callback is a business boundary. Normal reads, recovery, and local retries share
record authority. Once successful work transfers to acknowledgment, an unknown ACK does not rerun the callback.
Local success evidence is not durable across processes or holder generations: business effects remain at-least-once.

## Capabilities and boundaries

Capabilities include stable String/long routing; single-owner partitions; standalone/Cluster support; Redis-time
membership without a leader; online/release/offline wakeups plus periodic fallback; batch transport with per-record keyed
strict Tasks; same-slot holder-check + XACK; fixed source/group/stream domains; PEL reconciliation of unknown ACKs;
generation-aware record authority; ordered failure gates and exact retries; routeBlocked and hard raw/task/commit/retry
capacities; idle-qualified takeover coordinated with existing local work; shared/default and topic-isolated groups;
ordinary/Pipeline publishing; source isolation and local ownership snapshots.

It does not provide external exactly-once effects, ordering across partitions, global topic order, in-place repartitioning,
coordination between PROXY and PARTITION, a dead-letter queue, business compensation, a console, or cancellation of
already-issued external effects. Deduplicate using stable business-event facts, not a Stream record ID alone.

## Runtime architecture

```text
publish(topic, event, partitionKey, data) -> Java hash / sign mask / modulo -> physical Stream
 -> exclusive partition lock + consumer group / PEL -> current owner's Claim
 -> XAUTOCLAIM before new XREADGROUP
 -> per-record authority + historical PEL / actual-holder checks
 -> resolve topic/event -> frozen source/group/stream domain
 -> partitionKey -> domain PartitionRunner Task
 -> actual Future terminal state + ordered gate
 -> register CommitAttempt / transfer acknowledgment responsibility
 -> atomic holder-fenced Lua + XACK
```

One Proxy owns one RedisPartition. Each group owns a Stream namespace, consumer group, member ZSET, wake channel,
rebalance task, and polling container, reusing its Proxy's connection factory, value serialization, and execution
infrastructure. Physical keys use Spring UTF-8 StringRedisSerializer. Groups may override partition count, batch size,
poll timeout, and takeover thresholds.

### Components

| Component | Responsibility |
| --- | --- |
| `RedisProxy` | Bind source configuration, discover listeners, prepare groups, register listeners, then start |
| `RedisPartition` | Topic routing, publishing, and group lifecycle |
| `PartitionGroup` | Durable contract, Stream/group creation, membership, and rebalance |
| `Claim` | Physical partition lock, PEL recovery, normal reads, fencing, and drain |
| `LettuceDistributedLock` | Reentrant Lua lock, watchdog renewal, and three-state ownership checks |
| `BatchStreamMessageListenerContainer` | Claim polling lifecycle and business submission |
| `StreamPartitionRuntime` | Plans, hard capacities, Tasks/Futures, ordered gates, retries, commits, and complete drain |
| `PartitionRecordExecution` | Exclusive record execution through Task/retry/commit handoff |
| `PartitionExecutionPlan` / `PartitionExecutionDomain` | Frozen topology, fixed shares, and domain resource ownership |
| `StreamRetryCoordinator` | Exact coordinates or retained pages, wheel backoff, capacity release after definite completion |
| `StreamCommitCoordinator` | Register responsibility before ACK I/O; reconcile PEL/retry ACK without repeating success |
| `StreamPendingRecovery` | Retain scan barriers after uncertain takeover and recover already-moved, unhanded PEL |

The lock grants exclusive authority; member counts only determine fair holdings. Temporarily inconsistent membership
cannot grant two legitimate owners of the same lock. Fairness is a convergence objective, not the mutual-exclusion proof.

## Redis namespace

`default-group` is the source-wide namespace prefix and default consumer-group name.
Partition contracts, keys, slots, and migration scans require a consistent logical-key encoding: only Spring UTF-8
`StringRedisSerializer` is accepted, including custom `RedisProxy(String, RedisTemplate)` and fallback templates.
Other serializers reject before actual group construction or partition publication writes contracts/Streams.
Ordinary commands are unaffected. With partition enabled=false, explicit `init()` remains an inert return, while an
explicit partition publication still enters and validates the physical-key protocol.

For `default-group: SINGLE-CONSUME` and 64 partitions:

| Purpose | Default group | Isolated logical group `settlement` |
| --- | --- | --- |
| Streams | `SINGLE-CONSUME:0` … `SINGLE-CONSUME:63` | `SINGLE-CONSUME:settlement:0` … `SINGLE-CONSUME:settlement:63` |
| Consumer group | `SINGLE-CONSUME` | `SINGLE-CONSUME:settlement` |
| Members | `SINGLE-CONSUME:nodes` | `SINGLE-CONSUME:settlement:nodes` |
| Wake channel | `SINGLE-CONSUME:wake` | `SINGLE-CONSUME:settlement:wake` |
| Contract | `SINGLE-CONSUME:partition-contract` | `SINGLE-CONSUME:settlement:partition-contract` |
| Lock business key | `SINGLE-CONSUME:lock:<partition>` | `SINGLE-CONSUME:settlement:lock:<partition>` |

The actual lock key also includes `distributed-lock.prefix`, default `DISTRIBUTED-LOCK:`; operational tools must use the
configured value. `SINGLE-CONSUME:partition-topic-contracts` is a namespace-wide Hash, not group-local. Each topic's
URL-safe Base64 field fixes Stream prefix, count, resolved layout, and hash rule.

YAML group keys are short logical names without the default-group prefix. Namespace, group names, and topic mapping are durable layout.

The table shows standalone plain layout. Cluster AUTO resolves to colocated keys:
`{<streamPrefix>}:<partition>` and `{<streamPrefix>}:lock:<partition>`. The final prefixed lock and serialized Stream
must share a real slot for atomic holder-check + XACK. A lock prefix introducing a different earlier hash tag rejects
configuration before contract, Stream, or lock effects.

Before first contract creation, paginated SCAN covers both layouts' entire namespace, including every slot-owning Cluster
master. Only Stream keys with strict nonnegative decimal partition suffixes count as migration evidence.
Any existing partition Stream in either layout prevents creation: opposite layouts cannot mix, and sparse current keys
cannot establish the historical count. An unreadable master is insufficient evidence and also rejects.

Scanning does not isolate concurrent writers. Stop old publishing, drain or migrate Streams/PEL, and establish a fresh
namespace before reopening producers and consumers. Deleting a contract does not authorize adopting old Streams under a new count.

## Routing and ordering

String keys use:

```text
(partitionKey.hashCode() & Integer.MAX_VALUE) % count
```

Long keys use:

```text
(Long.hashCode(partitionKey) & Integer.MAX_VALUE) % count
```

A business key keeps its partition only while key type/value, count, topic-to-group mapping, and use of the partition
publisher remain stable. Null String publishing keys use process-local round-robin without business ordering.
Blank topic/event or null data writes nothing: synchronous publishing returns null, Pipeline skips that command.

Ownership guarantees a single authorized path, not a fixed Java thread. Do not carry cross-batch state in ThreadLocal.
The publishing key chooses the physical Stream but is not stored as that original value in the message protocol.
Consumers must derive local `partitionKey(data)` from stable body fields:

- Null creates one non-strict Task per record.
- Any Number uses `longValue()` and the primitive long Partition entry point.
- Other objects use their own hashCode through the Object entry point.
- The hash must stay unchanged until synchronous submit returns; the runtime does not retain the original key long-term.
- Same-plan, same-effective-hash work cannot overlap across batches. Collisions widen serialization/failure blocking.

Key computation must be local and stable across deserialization, restart, and redelivery. Identity hashes and mutable
collections/StringBuilder are unsuitable.

Only source scope accepts an explicit `partition()` Runner, called once per plan declaration. After candidate selection,
later declarations must return null or the same object. A default Runner is created only when the declaration commits.
Physical validation and readonly remote preflight precede permanent ownership by the Proxy/domain; no cross-proxy reuse.
A failed uncommitted declaration removes its candidate/scope when no other declaration depends on them, permitting corrected
configuration to retry. Candidate selection alone grants no shutdown ownership. Published ownership survives unrelated
declaration failure and runtime shutdown. Group/stream reject explicit Runners rather than ignoring them or falling back.

## Local execution domains and fixed shares

`stream.partition.executor.scope` changes local resource ownership, not Streams, consumer groups, locks, membership,
or publishing routes. Separate Redis groups alone do not isolate local capacity; choose group or stream scope as needed.
Ordinary PROXY subscriptions do not enter these domains.

| Scope | Domain/Runner count | Boundary |
| --- | --- | --- |
| `source` (default) | One per Proxy for all PARTITION sources | Shared resources and explicit Runner contract |
| `group` | One for default and each configured/programmatic isolated group | Independent shares for different groups and keys |
| `stream` | Sum of all group counts in the full topology | Independent shares for each physical Stream |

The default group's internal identity is empty. Isolated groups sort by unsigned UTF-8 bytes, then partition number.
Group/stream include configured unsubscribed groups in domains/quotas but do not create unsubscribed claims.
Identity, objects, and shares do not change on claim/release/reacquisition. Source scope works lazily on prepared groups;
publisher-only/PROXY-only applications create no consuming Runners.

Seven source-total budgets cover raw records, Tasks, commit attempts, commit records, parallel retries, unordered retries,
and routeBlocked. Group/stream reserve minima first, then evenly distribute the remainder in stable domain order, one
extra unit per domain until exhausted. Idle capacity is not lent. Raw/Task/commit-record/unordered-retry/routeBlocked
minima each cover the largest domain batch; commit-attempt and parallel-retry minima are one each. Worst-case ordered work
still needs one Task per record. Source scope checks actual Task needs; commit-record/unordered-retry cover the largest
physical batch and routeBlocked covers all raw capacity. Blocked-key/per-key-deferred limits retain their source/key semantics.

Isolated domains reserve full raw/Task/commit/failure-handoff capacity before XREADGROUP, XAUTOCLAIM, and rescan.
Any shortage backs off the whole acquisition. Unknown routing/evidence retains the page and its reservation; recovery
continues that reservation rather than acquiring it twice. ACK UNKNOWN independently holds commit capacity.
Exact recovery cannot hold the sole retry execution slot while waiting on another retained batch.
These are count limits, not byte or RSS bounds.

All domains share `(planId, effectiveHash)` ordering. One listener spanning topics/groups is one plan; the actual Claim
selects the domain. Prior business work, a failed head, or prefix ACK blocks same-key successors across domains.
Null keys remain independently unordered; collisions conservatively serialize.

`max-runners` defaults to 256, allowed 1..4096. `max-total-partitions` defaults to 4096 and counts all local Runner slots.
`-Dnasa.partition.partitions=N` determines slots, rounded up to a power of two by nasa-core; it is not the Redis count.
A mismatch between preflight and actual slots rejects reads. Many stream domains may require fewer local slots or a larger budget.

Automatic assembly collects and preflights declarations before creating subscribed groups. Programmatic order is
`init/isolate → registerListener → startAllGroups`. Registration rejects invalid/duplicate routes; full-topology errors
surface at startup. Every domain starts TimingWheel before Runner; final remote validation precedes opening all Claims.
Failure closes newly created local resources without deleting shared Streams, PEL, or contracts.

The automatic first pass freezes qualifier matching, mode, and partition declarations by Bean object identity, including
unmatched listeners. A later return-value change cannot select a new path. Aliases of one object register once; distinct
equal objects retain separate declarations. After start, new groups/routes/counts reject; identical initialization remains
idempotent. Programmatic isolated counts must match same-name configured groups, and initialized batch size cannot change
before unified activation. Configuration changes require a new runtime.

Runner/wheel health failure latches only its domain closed to new reads/submissions while keeping commit/drain duties.
It does not automatically migrate or reopen. Source readiness aggregates failure; healthy domains can continue subject to
backend availability, global shutdown, and cross-domain same-key gates. Stop signals reach all domains before draining;
each Runner must fully stop before its wheel.

## Declarative integration

### Minimal YAML

```yaml
nasa:
  redis:
    properties:
      primary:
        stream:
          partition:
            enabled: true
```

Defaults create 64 partitions under SINGLE-CONSUME, but consumption groups/claims require actual PARTITION listeners.
A publisher does not create a consumer runtime merely because the default count exists.

### Listener

```java
import com.fasterxml.jackson.core.type.TypeReference;
import io.github.nasaruntime.redis.cache.redis.ConsumeMode;
import io.github.nasaruntime.redis.cache.redis.RedisEventSingleListener;
import org.springframework.stereotype.Component;

@Component
public class SettlementListener implements RedisEventSingleListener<Order> {

    /** 业务作用：声明结算事件来源。参数说明: 无。返回: 结算 topic。 */
    @Override
    public String[] topics() {
        return new String[]{"contract:settlement"};
    }

    /** 业务作用：选择开仓事件。参数说明: 无。返回: 当前计划的 event。 */
    @Override
    public String event() {
        return "open-position";
    }

    /** 业务作用：选择持权分区消费。参数说明: 无。返回: PARTITION 模式。 */
    @Override
    public ConsumeMode mode() {
        return ConsumeMode.PARTITION;
    }

    /** 业务作用：声明订单解码类型。参数说明: 无。返回: 精确订单类型。 */
    @Override
    public TypeReference<Order> paramType() {
        return new TypeReference<>() {};
    }

    /** 业务作用：按账户约束执行顺序。参数说明: order 为当前订单。返回: 稳定账户键。 */
    @Override
    public Object partitionKey(Order order) {
        return order.uid();
    }

    /** 业务作用：处理一条订单事件。参数说明: order 为当前订单。返回: 正常返回后可确认，异常保留重试。 */
    @Override
    public void onEvent(Order order) {
        // 以稳定业务事件键保证外部副作用幂等
    }
}
```

PARTITION accepts only `RedisEventSingleListener<T>`. Redis reads batches while each callback processes one T.
Same-hash records may share a Task in Redis encounter order. The first callback failure blocks that key, skips the Task
tail, and retries the failed head using exact XPENDING + XRANGE coordinates and backoff.
Batch listeners belong to PROXY and reject in PARTITION. Task Future completion does not await separately launched
asynchronous work; `onEvent` must finish its business effect before returning.

| Mode | Behavior |
| --- | --- |
| `PROXY` | Ordinary Stream consumption; default |
| `PARTITION` | Physical-holder and local-key authority govern execution and acknowledgment |

PARTITION's group comes from the physical namespace; listener `group()` applies only to PROXY.
`autoDelete()` defaults false. Holder-fenced Lua XDELs only IDs actually XACKed by that invocation.
Deletion affects all groups sharing the Stream, so establish that none still needs the body.
PROXY retains Single/Batch, multi-field, NOACK/manual ACK, and asynchronous post-success deletion.

One PARTITION topic/event permits one plan; duplicates do not replace it. To reuse business logic between modes, declare
separate listeners calling a shared service. Their routes, acknowledgments, and lifecycles remain independent.

### Migrating consumption modes

`BOTH` is unsupported. Replace it with explicit PROXY or PARTITION. Removed `max-proxy-ledger-records`,
`max-proxy-fields-per-record`, and `proxy-pending-min-idle-ms` settings cause binding errors rather than being ignored.
Use PARTITION for physical authority, PEL recovery, and keyed Tasks; use PROXY for ordinary groups, multi-field and Batch
consumption. PROXY does not inherit the old ordinary-source field-success ledger, unique consumer epoch, or consumer-fenced ACK.

Stop or redirect old publishing, await old Handlers and ACK UNKNOWN, handle unread records and PEL, then stop consumers.
If the old path cannot drain, explicitly recover through idempotent business replay/compensation.
Do not clear PEL or mix new PROXY and old consumers in the same group. Local field-success evidence cannot be reconstructed
automatically in a new process. Scope changes do not migrate old ordinary Streams or Redis protocol state.

### Publishing

Prefer the already-selected Proxy:

```java
redisProxy.partition("contract:settlement", "open-position", order.uid(), order);
```

Publisher and listener should choose the same business ordering domain. Splitting an account's events by order across
physical partitions cannot provide account-level cluster order.

The facade is also available:

```java
import io.github.nasaruntime.redis.cache.redis.partition.RedisPartition;

RedisPartition.load(redisProxy)
        .publish("contract:settlement", "open-position", order.uid(), order);

RedisPartition.load("archive")
        .publish("contract:settlement", "open-position", order.uid(), order);
```

Overloads without event use topic as event. Producers can run without local partition consumption: YAML selects and caches
topic/group/count/prefix routing. All producers and consumers must still agree on durable contracts.

### Pipeline publishing

```java
LettucePipeline.Actuator actuator = LettucePipeline.open(redisProxy, null);
try {
    actuator.partition("contract:settlement", "open-position", order.uid(), order);
    actuator.partitionAsync("contract:settlement", "open-position", anotherOrder.uid(), anotherOrder);
} finally {
    actuator.pipeline();
}
```

Both forms enqueue in the current thread's batch and use ordinary partition routing. Synchronous writes await their
response when the physical segment sends; batch length may trigger a segment before finalization. Always call pipeline()
to send leftovers, return accumulated failures, and close batch state. Without a registered success action, async writes
do not wait and report failure through logs. Already-sent segments can take effect even if finalization fails.

## Full YAML and defaults

The example enables consumption and overrides an isolated group's batch/poll settings. The tables define defaults.
An isolated group requires count; unused ordinary Stream group settings can be omitted.

```yaml
nasa:
  redis:
    properties:
      primary:
        stream:
          poll-timeout: 500
          batch-size: 100
          group:
            order-events:
              order-consumer:
                consumer-name: order-consumer
                consumers: 1
                event-executor-enable: false
                auto-acknowledge: false
                batch-size: 100
                poll-timeout: 500
          partition:
            enabled: true
            default-group: SINGLE-CONSUME
            count: 64
            rebalance-ms: 3000
            min-idle-ms: 30000
            holds-check-interval-ms: 5000
            drain-timeout-ms: 5000
            key-layout: AUTO
            executor:
              scope: source
              max-runners: 256
              max-total-partitions: 4096
            local-consumer:
              max-in-flight-records: 8192
              max-in-flight-tasks: 4096
              max-pending-commit-attempts: 2048
              max-pending-commit-records: 8192
              max-in-flight-retries: 256
              max-blocked-keys-per-claim: 4096
              max-deferred-ids-per-key: 1024
              max-route-blocked-records: 8192
              max-pending-unordered-retries: 8192
              retry-initial-delay-ms: 1000
              retry-max-delay-ms: 30000
              ack-reconcile-initial-delay-ms: 200
              ack-reconcile-max-delay-ms: 5000
              poison-policy: BLOCK_CLAIM
            groups:
              settlement:
                count: 64
                topics:
                  - contract:settlement
                  - spot:settlement
                rebalance-ms: 3000
                min-idle-ms: 30000
                holds-check-interval-ms: 5000
                drain-timeout-ms: 5000
                batch-size: 200
                poll-timeout: 250
        distributed-lock:
          prefix: DISTRIBUTED-LOCK:
          lease-time: 30000
```

### Source-level properties

| Property | Default | Constraint and purpose |
| --- | --- | --- |
| `stream.partition.enabled` | `false` | No partition consumers when disabled; publisher routes still derive from YAML |
| `stream.partition.default-group` | `SINGLE-CONSUME` | Nonempty durable prefix for default and isolated groups |
| `stream.partition.count` | `64` | Positive default-group partition count |
| `stream.partition.rebalance-ms` | `3000` | Positive membership/rebalance interval |
| `stream.partition.min-idle-ms` | `30000` | Nonnegative XAUTOCLAIM idle threshold |
| `stream.partition.holds-check-interval-ms` | `5000` | Positive minimum interval between holder checks |
| `stream.partition.drain-timeout-ms` | `5000` | Positive per-Claim ownership drain budget; final shutdown still waits for local resources |
| `stream.partition.key-layout` | `AUTO` | Plain standalone layout; same-slot tagged layout on Cluster |
| `stream.batch-size` | `100` | Positive XREADGROUP count and XAUTOCLAIM page size |
| `stream.poll-timeout` | `500` | Positive XREADGROUP block time; affects idle shutdown latency |
| `distributed-lock.prefix` | `DISTRIBUTED-LOCK:` | Nonempty durable-contract field; no in-place rolling change; colocated lock/Stream must share a slot |
| `distributed-lock.lease-time` | `30000` | At least 3 ms; watchdog renews about every third of a lease |

Source lock settings override global `nasa.redis.distributed-lock.prefix`/`lease-time`, then built-in defaults apply.

### Local hard capacities

Keys are relative to `stream.partition.local-consumer`:

| Property | Default | Purpose |
| --- | --- | --- |
| `max-in-flight-records` | `8192` | Raw reservations before XREAD across physical Claims |
| `max-in-flight-tasks` | `4096` | Proxy Task limit |
| `max-pending-commit-attempts` | `2048` | Active and unknown-ACK commit attempts |
| `max-pending-commit-records` | `8192` | Record IDs held by commits |
| `max-in-flight-retries` | `256` | Authorized exact/page retries |
| `max-blocked-keys-per-claim` | `4096` | Ordered blocked-key limit; reaching it pauses reads |
| `max-deferred-ids-per-key` | `1024` | Deferred coordinates per key |
| `max-route-blocked-records` | `8192` | Pages retained for unknown routing/evidence or recovery capacity pressure |
| `max-pending-unordered-retries` | `8192` | Null-key failure coordinates |
| `retry-initial-delay-ms` / `retry-max-delay-ms` | `1000` / `30000` | Business, unexecuted-tail, and page-recovery backoff |
| `ack-reconcile-initial-delay-ms` / `ack-reconcile-max-delay-ms` | `200` / `5000` | Unknown-ACK PEL-check backoff |
| `poison-policy` | `BLOCK_CLAIM` | Sole supported policy: retain PEL and pause unknown-route sources |

Group/stream use full-topology minima; source checks actual task demand. Shortage does not evict registered ACK UNKNOWN,
gates, or recovery duties. Ordered gates reserve for a full batch before its first Task.

### Resuming after temporary capacity pressure

Full unordered retry, ordered gate, or per-key deferred capacity pauses new reads only for that source, retaining holder
generation and existing retry/commit authority. Unhanded work becomes a bounded retained page with original PEL order and
raw quota, not an unbounded wait list.

If a failed callback cannot register an exact retry, its original batch retains the coordinate. After active Task/commit
handoff, page recovery returns Task and unused commit quotas so older work can free capacity. Backoff uses retry delay
settings; each attempt rereads PEL/body and rechecks authority, skipping acknowledged records. Once handed to execution,
exact retry, or commit, reads resume automatically without restart, migration, or an extra wakeup.

route_blocked_batches/records and raw usage expose protection; readiness remains unavailable until the obligation
converges and other health conditions hold. Persistent business failure or ACK UNKNOWN has no fixed recovery deadline.
An oversized batch, unsafe retention, stop, or lost authority closes the source and leaves pending work to a later owner.

### Isolated-group properties

| Property | Default | Purpose |
| --- | --- | --- |
| `groups.<name>.count` | Required | Positive routing modulus |
| `groups.<name>.topics` | `[<name>]` | Empty/omitted means the logical name itself; otherwise listed topics share the group |
| `groups.<name>.rebalance-ms` | Parent `3000` | Group rebalance interval |
| `groups.<name>.min-idle-ms` | Parent `30000` | Group takeover threshold |
| `groups.<name>.holds-check-interval-ms` | Parent `5000` | Holder-check interval |
| `groups.<name>.drain-timeout-ms` | Parent `5000` | Per-Claim authority wait, not final resource cleanup time |
| `groups.<name>.batch-size` | `stream.batch-size` | Read/recovery page size |
| `groups.<name>.poll-timeout` | `stream.poll-timeout` | Blocking-read timeout |

Specify only needed overrides, often count/topics/min-idle-ms for slow work. Qualifiers configure independently under
their source path; listener `qualifiers()` selects sources. Identical keys in different Redis sources have no shared exclusion or order.

## Membership and rebalance

Each group periodically runs Lua using Redis TIME, writes its session with expiry `now + 3 * rebalance-ms`, removes expired
members, and returns the live count. Session identity combines application name, node number, and a per-run UUID, separating
processes, contexts, and restarts. A new owner recovers old consumers' PEL after the idle threshold.

```text
fair = max(1, ceil(partitionCount / aliveNodes))
```

Excess holders drain/release high-numbered partitions; underfilled nodes claim from low numbers without blocking.
Occupied locks retain failed placeholders with backoff and wake on release notification.
Periodic and notification-driven rebalances share a single-flight gate. The cap is a convergence rule, not a deterministic
node assignment or consistent-hash partition table.

### Convergence timing

Online: write membership → initial greedy claims → start periodic work → publish online wakeup.
Existing nodes recalculate fair share and drain excess claims; released partitions wake contenders.

Graceful exit: stop rebalance, remove the session, stop wake subscription, drain callbacks, release locks, and publish offline.
Notification grants no authority while an old lock remains held.

Abrupt exit: membership usually expires within three rebalance periods; locks expire after their remaining lease.
Another node then claims, recovers idle-qualified PEL, and begins new reads.
Takeover depends on membership expiry, remaining lock lease, PEL idle, Redis command timeouts, and scheduling.
A shorter rebalance interval cannot bypass a live lock.

## Durable contracts and rolling changes

Consumers preparing a group and publishers resolving a route atomically establish or validate:

```text
schema=5;count=<count>;layout=<plain|colocated>;lock-prefix-b64=<encoded-prefix>;hash=java-hash-sign-mask-mod
```

The contract fixes count, resolved layout, lock prefix, and hash algorithm. Differences reject before group creation or
publication. First creation proves neither layout contains historical partition Streams; sparse existing keys cannot
establish the old modulus. An existing matching current-schema contract avoids repeating full-topology scans at every
startup. UTF-8 String key encoding is a prerequisite rather than a tunable contract field.

Topic routes atomically bind in `<default-group>:partition-topic-contracts`. Publishers, Pipeline calls, and consumers
validate identical prefix/count/layout/hash before caching or opening. A multi-topic listener validates every field before
writing missing fields; a conflict cannot leave partial inactive routes. Known isolated-topic conflicts reject before
XGROUP, container start, or local publication.

Readonly remote preflight precedes declaration. registerListener publishes the local declaration; startAllGroups performs
final atomic topic registration only after every wheel, Runner, and taskType is ready, then opens consumption together.
A failed final Redis call closes all domains from that startup. Shared contracts created by init/isolate or publishers
are not deleted during local rollback.

Rebalance, idle, holder-check, drain, batch, and poll settings are operational tuning outside the durable contract.
Roll them gradually and observe holdings, PEL, and slow callbacks. Count, namespace, group name, topic mapping, layout,
and lock prefix require a new namespace with old producers stopped and old Streams/PEL drained before coordinated switching.
Deleting a contract does not migrate data or reestablish key ordering.

Older contract schemas do not establish the current proof:

- schema=1 lacks physical layout; do not infer plain or colocated.
- schema=2 excludes the opposite layout only within the old count, not its complete namespace.
- schema=3 proves the opposite namespace empty but not higher historical indexes in the current layout.
- schema=4 excludes current indexes at or above count, but lower sparse keys cannot prove the original count or that count was not enlarged.

Stop old writers/consumers, inspect required complete namespaces on every master, handle all historical Streams/PEL and
locks, and establish the current contract in a fresh namespace. Never merely delete a contract while old nodes may write.
Keys from another serializer also require draining/migration using the old encoding before adopting UTF-8; changing the
template while reusing a logical default-group is not sufficient.

## PEL takeover and acknowledgment

### Recovery scheduling and authority

Consumer groups begin at `0-0`, allowing messages published before consumers to be read.
A Claim checks the holder, scans XAUTOCLAIM from 0-0 in pages using min-idle-ms, rechecks authority after each response,
and only after recovery proceeds to `XREADGROUP ... >`.

Idle eligibility does not revoke existing local Task/retry/commit duties. Record authority incorporates physical coordinates
and source generation; an existing executor keeps responsibility. A newly owned historical record rechecks PEL before
invoking its body. Unknown PEL/holder evidence retains the whole page and capacity and blocks later reads.
Capacity pressure retains and resumes the page; stop, definite loss, or unsafe retention leaves it to a later owner.

A timed-out takeover may already have moved PEL and reset idle. Keep the scan cursor, new-read barrier, and recovery duty.
After backoff, rescan the current consumer's PEL to recover already-moved but unhanded records without waiting another
min-idle interval. First await registered Tasks, exact retries, and commits, then revalidate PEL/body in ID order.
Unknown holder evidence keeps known bodies and capacity until it is resolved.

Transient takeover errors can recover within the same holder generation. Readiness stays closed until all unhanded pages
and the current scan converge. Incomplete cursors or a per-round scan limit retain the follow-up flag.
Explicit release, stop, or known lost lock ends retries/new delivery while preserving unresolved PEL.

### Per-record boundaries

A fetched recovery body is not execution authority. The handle covers Task, Future, and transfer into retry or commit.

| Observed state | Recovery behavior |
| --- | --- |
| Same-generation record already executing | No second Task; original executor owns handoff |
| Pending CommitAttempt owns it | Do not repeat successful callback; original chain reconciles PEL/ACK |
| PEL absent or moved after authority acquisition | Complete this source's duty without old-body execution or ACK for another owner |
| PEL belongs to this source and authority holds | Parse completely, reserve capacity, then submit |
| Any pending member has uncertain PEL/holder evidence | Retain full page/raw/recovery driver; publish no page Task until evidence is definite |
| Recovery capacity temporarily full and original page retainable | Pause reads, retain authority/order/raw quota; resume after existing work releases capacity |
| Oversized demand, unsafe retention, stop, or lost authority | Close source and leave unresolved PEL to a legitimate owner |

At most one handle exists per stream/group/id in this runtime, bounded by admitted raw/retry capacity.
This does not recover success evidence lost in a crash or imply external exactly-once effects.

### Atomic ACK and data retention

Register CommitAttempt before Redis I/O. One Lua script checks actual holder, XACKs exact IDs, and optionally XDELs only
IDs whose XACK returned one. Definite lost authority or consumer movement prevents the old source from acknowledging new-owner pending work.

Unknown timeout/disconnection leaves ACK PENDING/UNKNOWN and uses wheel backoff with XPENDING. Absence means the duty has
converged; ownership by the same source retries only acknowledgment. Failed/unexecuted/null-key work registers exact
coordinates. An ordered key blocks successors until its earliest unresolved coordinate completes; other keys can progress.

Unknown topic/event/data, deserialization, plan, or key uses BLOCK_CLAIM: keep the whole page in PEL, pause the source, and
reconstruct original Redis order. Never downgrade to null-key or discard it. If PEL remains but an external delete/trim
removed the body, record `pel_tombstone` as data loss and clear stale PEL under current fencing, not as business success.

Retries store coordinates, plan/hash/generation, and a failure summary rather than business data. Exhausted retry counts
do not ACK. A future DLQ integration would first have to prove durable DLQ insertion before acknowledging the original.

## Fencing and business idempotency

Claim acquisition atomically publishes immutable holder, new generation, activation, stopping, and lost-authority state.
Reacquiring on the same thread may reuse holder text but always advances generation. Snapshot/check operations read the
complete state; intervening changes reject execution. Stop/loss closes admission without changing the old resource-domain ownership.

Every raw reservation freezes authority before Redis I/O. Normal reads, takeover, and current-consumer rescans carry it
through coordinates, decoding, routing, gates, Tasks, and retries, without replacing it from the current generation.
Submission checks whole-batch snapshot consistency; every callback rechecks immediately before invocation.
Loss during fetch/parse/queue/recovery prevents later business calls and ACKs; capacity returns to its original pool.
A new legitimate generation must reread bodies and establish its own evidence.

Successful prefixes and CommitAttempts retain the Task's original source/generation/holder. Registration, every ACK
(including separate deletion-policy calls), and PEL reconciliation recheck that snapshot. Redis receives the frozen holder.
Invalid success evidence cannot borrow new authority; it releases old resources and leaves PEL. Late old responses cannot
invalidate new authority or clear new-generation ordering gates.

Exact/route retries and rescans check the actual holder after body reads and bracket the check with local generation/stop
validation. UNKNOWN submits no Task and retains coordinates/gates/capacity for bounded backoff; rescans retain page and barrier.
Definite loss closes local authority immediately. A late valid holder response cannot override local stop or generation change.

Final ACK uses one atomic Lua operation rather than separate holdsStatus and XACK commands. GC pauses, failed renewal,
expiry, or takeover prevent an old Claim from deleting work assigned to a new owner. This constrains Redis-side behavior
only: an old owner may already have committed an external transfer. Use a stable business event key, conditional write,
or target-validated fencing token.

Set holds-check interval well below lease duration while allowing network/pause margins. Lease and watchdog renewal must
cover normal business pause windows; more frequent checks increase Redis EVAL traffic.

## Shutdown and drain

Proxy destruction closes RedisPartition before ordinary subscriptions, locks, executors, and connections, keeping
dependencies available for final ACK checks and lock release.

1. Close partition publishing, cancel unsent Pipeline commands, and await terminal outcomes of already-sent writes.
2. Close reads/dispatch/raw admission/new retries and cancel unstarted Submissions. Running listeners are not forcibly interrupted.
3. Signal every group/Claim before sequential group cleanup: remove membership, unsubscribe wakeups, stop containers,
   and drain within Claim authority budgets. Expiry invalidates generation before returning unresolved PEL and releasing
   ownership; late Futures cannot ACK. Offline notifications do not bypass a still-held lock.
4. After source closure, await PollRecordPermit, batches, Tasks/Futures, CommitAttempt, ACK I/O, RECOVERY, rebalance, and
   already-authorized retries.
5. After all local duties and the dedicated waiting executor actually finish, stop each exclusively owned Runner, then its wheel.

Stopping retry registration cancels only unstarted exact/page recovery. Running I/O retains registration counts,
DrainToken, and raw capacity until its stack returns and releases both execution and retained resources.
Loss of authority is not completion. Every returned I/O rechecks admission and original authority; after stop it issues
no further body read, missing-body ACK, or callback and does not reopen the source. Already-issued I/O still needs a terminal outcome.

After ACK/PEL I/O, one CommitAttempt finalizer cancels reconciliation, releases capacity, closes DrainToken, and only then
removes the exact registration. Capacity-lock waits or cleanup exceptions retain registration. Commit close timeout
returns pending IDs to PEL and closes further queries/policy-split ACKs while active I/O still owns capacity and drain duty.

`drain-timeout-ms` is per-Claim authority waiting, not process termination. Group waits include scheduling margin and
groups close sequentially; termination grace must cover active groups and actual callbacks. Within budget, the owner holds
the lock through final ACK. After expiry, remote ownership releases but a late waiter keeps sole ownership of Task data and
local resources. External effects still require idempotency.

Closed admission or an expired wait does not mean termination. Synchronous stop and stop(Runnable) complete only at the
shared actual-resource terminal boundary. One-shot destroy cleanup may hand unfinished domains to background/later
lifecycle completion. Claims register RECOVERY before submission and release it only on rejection or actual return.

The Proxy command queue closes admission before final drain. Previously obtained queue references obey the same gate:
accepted slots finish through the final consumer; late slots fail their futures and recycle parameters without sending.
An empty queue does not mean the consumer's last batch has completed.

Spring shutdown and RedisProxy.destroy normally manage this lifecycle; manual runtimes need explicit closure.
Submission checks, submit, and handle publication share a barrier with shutdown cancellation; result notifications run
after releasing it. A synchronous metric callback may request stop(Runnable), which closes admission and transfers cleanup
to one background owner awaiting the callback's return. Synchronous stop/destroy inside that activity cannot await itself
and throws after transferring responsibility. Use the callback API for actual completion. Cancellation counts publish
outside the barrier only after confirmed cancellation.

## Observation and operations

`executionDomains()` exposes every domain, including unsubscribed groups: scope/domainId/group/physical number, quotas,
usage, Runner/wheel health, and actual stopped state. Source has no group/number, group has no number, and stream has both.
`runtimeMetrics()` aggregates counts, takes maximum ages, and counts shared ordered gates once. Sampling sends no Redis commands.

`stream_partition_domain`, `stream_partition_domain_quota`, and `stream_partition_domain_health` register once with
qualifier/scope/domain/group/partition labels. They exclude plan ID, owner, consumer session, record ID, and business key.
Domain indexes are topology-local, not global business identities.

### Local ownership snapshot

```java
Map<String, List<Integer>> held = RedisPartition.load(redisProxy).claimedPartitions();
```

The map lists held indexes per logical group, using `<default>` for the shared group. It is a point-in-time local view,
not proof of cluster-wide coverage or uniqueness; combine membership, locks, and Stream state.

With Micrometer and a Spring MeterRegistry, the runtime registers low-cardinality meters automatically. Prometheus can
export them through the application's existing registry/Actuator endpoint. No additional Web service or collection thread
is required without a registry. Do not label metrics with business keys, record IDs, trace IDs, payloads, or exception text.

Registry ownership is explicit:

- Assembly retains top-level Composite registries and excludes their already-propagated children. Two top-level
  Composites sharing an actual backend are rejected as ambiguous for registration and single-event recording.
- Configure Composite membership and top-level/leaf filters before bridge creation. Runtime add/remove closes the bridge
  and rejects further recording; rebuild with a new bridge or context. Id mapping must stay deterministic and stable.
- An existing same-ID application meter is skipped without writes or removal. Only synchronous creation events establish
  ownership of new top-level/leaf objects.
- After top-level filters finish and before facade publication, official child construction reserves initial leaves using
  the real mapped facade ID. SLOs, percentiles, histograms, windows, precision, expected bounds, and Timer PauseDetector
  propagate fully; leaf filter mapping/merging follows Micrometer's normal order.
- Top-level and actual-leaf configuration/creation gates cover reservation, propagation, and rollback. An occupied final
  coordinate rolls back only newly created coordinates before facade publication. Locks cover this top-level and its
  real leaves, ordered top-level first and then stable leaf identity; independent registries do not share a global lock.
- Nested Composites follow nonCompositeDescendants and propagate directly to real leaves; intermediate filters do not
  participate. Missing mapped IDs, complete child construction, verifiable propagation callbacks, or shared
  register/remove creation gates cause registration to reject rather than removing meters by unproven identity.
- Closure removes the old facade, checks/removes still-owned initial leaf objects within their creation gates, then invokes
  application onMeterRemoved. An application may register a new same-ID facade without inheriting leaves pending deletion;
  replaced application leaves remain untouched.
- Backend-derived Gauges for Timer/DistributionSummary use synchronous creation evidence and real-parent association.
  Before parent removal, native ID-only cascade relations are detached; owned derivatives are identity-checked and removed
  after the parent but before the application parent-removal callback. Replaced/preexisting/unrelated derivatives survive.
  Failed registration uses the same evidence for cleanup. An inaccessible backend association table rejects registration.
- Detached initial children still use the same cleanup rules. Newly added children are outside initial evidence: topology
  rejection removes proven original objects but preserves unproven new-child meters for the topology-changing application.
  Replacing a bridge removes old coordinates before binding new ones.

Startup logs include lease, takeover thresholds, drain budget, and observed listener P99.
Snapshots cover batch/Task/retry/ACK UNKNOWN/routeBlocked/tombstone counts and ages; in-flight batch/Task/commit/ACK/retry/
rebalance ownership; fixed-bucket approximate listener P99; raw/Task/commit/retry capacity and waits; ordered BusinessPhase/
CommitPhase, oldest blocking age, consecutive failures, deferred and pending-confirm IDs; claims/releases/loss/takeover/
fencing/shutdown timeouts.

Per-group gauges are `node_alive`, `claimed_partitions`, `fair_target_partitions`, `claim_generation`, `pel_pending`,
`pel_oldest_idle_ms`, `owner_convergence_ms`, `pel_takeover_ms`, `lock_self_checks`, `wake_signals`,
`rebalance_fallbacks`, and `drain_timeouts`, labeled by qualifier/group/instanceId.
Other snapshots use `stream_partition_runtime{result="..."}` with predefined result names.
Group PEL count and oldest idle use complete paginated control-plane sampling; failure reports -1 rather than a partial
Claim total. Scrapes read caches without Redis I/O.

| Meter | Scope |
| --- | --- |
| `stream_partition_tasks` | qualifier/instanceId/stable subscription/mode/ordered/fixed outcome |
| `stream_partition_key_duration` | Plan, null/number/string/object key category, and success/failure |
| `stream_partition_batch` / `stream_partition_ordered_bucket` | Redis batch, split Task, and ordered-bucket sizes |
| `stream_partition_task_latency` | Fixed queue/listener/future phases |
| `stream_partition_submissions` | Submit/cancel results |
| `stream_partition_recovery` | Exact/route/PEL recovery |
| `stream_partition_ack` | Fencing and XPENDING outcomes |
| `stream_partition_runner` | Started/healthy/failed-partition/count by stable subscription and Runner |

Subscription labels derive only from configured topic/event/group, not internal plan ID.
Together, these meters cover capacity, waits, unexecuted terminal states, gate phases/ages, repeated failure, ACK classes,
and Runner health. Micrometer remains optional.

Diagnostic commands:

```text
ZRANGE <streamPrefix>:nodes 0 -1 WITHSCORES
GET <streamPrefix>:partition-contract
HGETALL <default-group>:partition-topic-contracts
XINFO STREAM <streamPrefix>:<partition>
XINFO GROUPS <streamPrefix>:<partition>
XPENDING <streamPrefix>:<partition> <streamPrefix>
```

These examples use plain Streams. COLOCATED uses `{<streamPrefix>}:<partition>`; member/contract keys do not gain that tag,
and the consumer group stays `<streamPrefix>`. Send Cluster commands to the target key's node and avoid blocking whole-keyspace scans.

### Common symptoms

| Symptom | First checks |
| --- | --- |
| New node holds no partitions | Enabled flag, listener qualifier, member ZSET, lock TTL, periodic rebalance |
| Uneven distribution after scale-out | Old-owner drain, release wakeups, rebalance/drain intervals |
| Slow takeover after exit | Remaining lock lease, membership expiry, PEL idle |
| Partition contract mismatch | Count, resolved layout, lock prefix, namespace, old-contract migration |
| Topic route mismatch | Consistent group/count/layout across all producers and consumers |
| Growing PEL | Callback failures, routeBlocked, ACK UNKNOWN, idle threshold, duration, Runner health |
| Same business object overlaps | Stable same-type publishing key, bypassed publisher, count or topic mapping changes |
| routeBlocked source | Payload/plan/key/serialization, PEL/holder evidence, retry/gate capacity |
| Shutdown exceeds expectations | Active groups, callbacks, drain budget, Redis command timeout |

## Tuning

### Partition count

Count affects parallelism, Streams/locks, and durable routing. Size for peak concurrency, processing duration, and future
nodes rather than matching today's node count. Too few partitions constrain concurrency; too many add Claim and operational cost.
Use isolated groups plus group scope for local slow-topic quotas, or stream scope for per-Stream shares. Larger batches
cannot remove shared-backend or same-key constraints.

### Batch size and polling

Larger batches can improve network throughput but increase routing work, Task/commit demand, memory peaks, and routeBlocked
extent. Shorter poll timeout speeds idle shutdown while increasing empty polls. Group overrides separate throughput/latency
needs. Batch size also controls takeover page size and hence recovery work per round.

### Takeover and lease timing

Default min-idle and lock lease are 30 seconds. A low idle threshold can move still-legitimate slow work; a short lease
risks loss during GC/network pauses; a long lease delays crash recovery. Holder checks should be well below lease duration.
Drain budget should cover most normal callbacks but cannot replace business timeouts/cancellation.
Choose values from real listener latency, Redis RTT, JVM pause, container termination grace, and recovery requirements.

## Integration checklist

- All endpoints agree on UTF-8 String key encoding, source, namespace, groups, count, layout, and lock prefix.
- Ordered messages use stable, consistently typed keys; null means deliberately unordered.
- PARTITION uses Single listeners deriving keys from stable body fields.
- External effects use stable-event idempotency.
- Isolated groups explicitly configure count and only necessary overrides.
- Evaluate idle threshold, lease, holder-check period, and drain timing together.
- Alert on PEL, lag, oldest idle, members, holdings, and callback failures.
- Do not change a durable contract in place.
- Hard capacities cover each effective batch; finish old-layout Stream/PEL migration before Cluster switching.
- Shutdown grace covers all active groups; Runner, wheel, and Redis connections outlive partition drain.
