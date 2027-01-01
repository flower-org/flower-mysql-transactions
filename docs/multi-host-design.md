# Multi-host pools with failover (design, not implemented)

Status: **revision 4.1** (revision 4 plus the corrections from Codex's review of it, §15.3), 1 January 2027. Nothing is implemented. Every threshold and policy in §14 awaits the
owner's approval. Two routing strategies and three consistency policies are selectable, so measurements can decide the
production default. **Neither is selected.**

Revision 4 answers Codex's four findings on revision 3 (§15.2). The accepted parts are unchanged:
- establishment is bounded end to end, with a per-attempt client (§5.7);
- the checkout order is now acquire → prepare → validate → register → complete (§5.2);
- in-doubt resolution needs positive evidence from the Primary component, and inconclusive results propagate through
  the soak (§7.3, §10);
- confirmed lag attribution needs evidence about the specific record (§9.2).

Revision 3 answered Codex's review of revision 2 (§15):
- the connection budget is now accounted at the physical connection factory, with a proof and regression sequences
  (§5.5);
- `ON_SWITCH` covers checkouts in progress, nested switches, barrier failure and commits whose outcome is unknown (§7.3);
- the harness classifies each failure three ways (§9.2);
- `RANDOM` has two budget policies (§6.2).

Scope: every module that uses the Vert.x MySQL client: flower-mysql-transactions, flower-persistence-mysql, Ephemra,
FLockerMySql and flower-cluster. All take a caller-supplied `Pool`; all depend on flower-mysql-transactions.

References are to the repository root. `vsc/` is `vertx-sql-client/`, the pinned 5.2.5 checkout; its one local change,
`24d2fa48`, is in the MySQL codec and unrelated to pooling. `core/` is `vertx-core-5.2.5-sources.jar`. *(T0)* marks a
claim Codex confirms on MariaDB 11.4.5 before results are interpreted (§13.2).

## 1. Summary

- **One routing core, two strategies.** A `RoutedPool` implements `io.vertx.sqlclient.Pool` over one Vert.x pool per
  member:
  - **`AFFINITY`**: a home member per client, moved on failure.
  - **`RANDOM`**: a random healthy member per checkout, in `STRICT_RANDOM` or `REUSE_PREFERRED` variants.

  Health, attribution, exclusion, recovery, the budget and diagnostics are shared. Fixed single-endpoint pools remain
  the control, untouched.
- **Consistency, set separately:**
  - **`NATIVE`**: `wsrep_sync_wait = 0`.
  - **`CAUSAL`**: 7 on every routed connection.
  - **`ON_SWITCH`** (`AFFINITY` only): causal from a switch until the old members are drained, then a barrier.
- **Each transaction stays on one physical connection.**
- **The budget is enforced where physical connections are made.** A ledger in the connection factory decorator reserves
  a permit before each connect. It releases the permit exactly once: when the connect fails, or when the socket's
  Netty `closeFuture` completes. A connect that finds no permit is deferred, not attempted. `Pool.size()` is no longer
  used for anything. Abandoned connects and late successes keep their permit until their socket closes, so the bound
  holds through timeouts.
- **`RoutedConnection`** wraps the delegate's connection, and `PhysicalConnections` and `GuardedTransactions` unwrap it,
  as they already unwrap `GuardedConnection`. It gives:
  - exact borrow tracking;
  - observation of every statement on every path;
  - validation of the checkout epoch at hand-out;
  - knowledge of which statements were in flight when a connection failed: **in-doubt commits**, resolved explicitly
    (§7.3).

## 2. What the incident showed

Evidence is in `flower-cluster/build/benchmark/preview-20270101/`. Endpoints were 51, 52 and 53 at offset 2: bench-0 and
bench-3 on big53, bench-1 on big51, bench-2 on big52.

| UTC | Event |
|---|---|
| ≈08:08:18 | Last successful heartbeats (inferred: ABANDON is 7 s later) |
| 08:08:24–25 | All four executors' heartbeats time out and they `ABANDON` (`trials/g1-2-c300/run.log:1-16`); local validity 10 − 3 = 7 s |
| 08:08:26–28 | big53 declared inactive (`evs.suspect_timeout = PT5S`, `big51/departure.txt`); two-member primary |
| 08:09:02 onwards | bench-0 and bench-3 fail to re-establish 32 times, "insert didn't complete within PT7S" (`run.log:184-186`); bench-1 and bench-2 recover |
| 08:12:33 | big53 link down (`big53/kernel-incident.txt`) |

Commits stalled on every member until the eviction, so no routing choice could have saved those heartbeats. What
routing fixes is the executors left pinned to a dead member, whose connections hang rather than being refused.
Surviving a membership change is a question of Galera's eviction time versus Ephemra's validity (§16, Q1).

## 3. Constraints from our code (verified)

### 3.1 Pool and connection use

- No module builds a pool. `ClusterExecutor.builder(Pool, …)` (`flower-cluster/…/ClusterExecutor.java:442`),
  `heartbeatPool` (`:2844`), `ClusterFlowCreator.builder(Pool)` (`ClusterFlowCreator.java:78`), `MySqlFlowStore(Pool, …)`
  (`flower-persistence-mysql/…/MySqlFlowStore.java:171-221`), `MySqlEphemraStore(heartbeatPool, sweepPool, …)`
  (`Ephemra/…/MySqlEphemraStore.java:196-252`), `MySqlFLockerEngine(Pool, …)` (`F-Locker/FLockerMySql/…/MySqlFLockerEngine.java:181-193`).
- The paths a statement can take:
  - guarded transactions, through `getConnection()` (`GuardedTransactions.java:207`);
  - standalone autocommit statements on checked-out connections: submission (`MySqlFlowStore.java:366-389`) and Ephemra's
    heartbeat, snapshot and mark (`MySqlEphemraStore.java:537-564`);
  - pool-level queries: `MySqlFlowStore.java:859, 938`, pick-up `ClusterExecutor.java:1943` and sweep `:2564`.
- Only `PhysicalConnections.close` (`flower-mysql-transactions/…/PhysicalConnections.java:45-61`) and
  `GuardedTransactions.inTransaction` (`GuardedTransactions.java:185-190`) type-check connections. Both already unwrap
  `GuardedConnection`. Nothing else in the five modules casts a connection.
- Connection methods used: `query`, `preparedQuery`, `prepare` (`GuardedConnection.java:153-158`), `closeHandler`
  (`MySqlEphemraStore.java:629, 635, 669`), `transaction()`, `isSSL`, `databaseMetadata`, `close`.
- Commit outcome: the epilogue decides. A `MySQLException` means not committed; anything else means
  `CommitOutcomeUnknownException` (`GuardedTransactions.java:316-331`). A failed checkout means not started (`:211-216`).
- No production code sets `wsrep_sync_wait`, and Ephemra's README asks for 0 (`Ephemra/README.md:102-109`). `CAUSAL`
  is an experiment against that guidance.
- `OwnershipLostException` carries resource, lock and generation (`F-Locker/FLockerMySql/…/OwnershipLostException.java:11-31`).
  `FlowWriteConflictException` carries only a message (`flower-persistence-mysql/…/FlowWriteConflictException.java:11`).

### 3.2 Read-your-writes across transactions (predicted, to be measured)

With `wsrep_sync_wait = 0`, a member may not yet have applied a commit that another member acknowledged. A conditional
statement that matches nothing because the row isn't there yet writes nothing, and its empty transaction commits
without certification. Atomicity doesn't help: a transaction reads its own member's applied state, locking reads
included.

| # | Earlier commit | Later statement | On a lagging member |
|---|---|---|---|
| 1 | Node insert (`MySqlEphemraStore.java:292-309`) | Heartbeat `UPDATE` | `RECORD_NOT_FOUND` loss; anomaly `EXPIRED_WHILE_HEALTHY` (`HeartbeatFlow.java:328-340`) |
| 2 | Lock, `executor_node` (`ClusterExecutor.java:606-619`) | Acquisition | `LOCK_GONE` (`:2249`) |
| 3 | Acquisition | Fence (`ClusterStoreHook.java:66`) | `OwnershipLostException` (`MySqlFLockerEngine.java:643-648`), not retried (`MySqlFlowStore.java:1120-1135`) |
| 4 | Save N | Save N+1 (`MySqlFlowStore.java:738-755`) | Spurious `FlowWriteConflictException` (`:790-794`) |
| 5 | Acquisition or final save | `releaseStandalone` (`ClusterExecutor.java:834-837`) | `NOTHING_TO_RELEASE`, release delayed |
| 6 | Creation of unknown outcome | Existence check | "No record" though stored |

F-Locker's safety across members rests on certification of the rows it writes (`MySqlFLockerEngine.java:114-119`).
The correctness checks in every arm test that claim rather than assume it.

### 3.3 Clocks

Due checks use the member's clock (`flower-cluster/…/CandidateQuery.java:36`). Members must be time-synchronized, and
the harness records their offsets.

## 4. Vert.x extension points (verified)

- **`connectingTo(List)`** is a round-robin supplier (`vsc/vertx-sql-client/…/impl/ClientBuilderBase.java:71-73`,
  `impl/Utils.java:58-68`). It has no failover and no attribution; a failed connect fails its waiter
  (`core/…/internal/pool/SimpleConnectionPool.java:249-258, 352-431`). It also overflows after 2³¹ connects (`Utils.java:64`).
- **`connectingTo(Supplier)`** is called once per physical connect (`impl/pool/SqlConnectionPool.java:93`), concurrently
  (`core/…/CombinerExecutor.java:53-68`). It never sees the outcome.
- **`withConnectHandler`**: successful connects only (`SqlConnectionPool.java:123-131`), no veto.
- **`MySQLDriver.createConnectionFactory`** is public and overridable (`vsc/vertx-mysql-client/…/spi/MySQLDriver.java:84-86`).
  `ClientBuilder.pool(Driver)` takes any driver (`vsc/vertx-sql-client/…/ClientBuilder.java:38-44`). A
  `ConnectionFactory` decorator sees every connect's options and result.
- **Physical close is observable without wrapping:** the factory returns a `SocketConnectionBase`, as
  `PhysicalConnections` already relies on. `socket()` is public
  (`vsc/vertx-sql-client-codec/…/SocketConnectionBase.java:153`), and its channel's `closeFuture` completes once when
  the socket closes, for any reason. A listener added to it doesn't disturb the connection's own `closeHandler`
  (`:147`).
  - **Dependency:** internal types (`NetSocketInternal`, `SocketConnectionBase`), the same kind `PhysicalConnections`
    uses. The decorator refuses any connection of another shape, and a unit test pins it.
- **Abandoned connects aren't cancelled.** A cancelled waiter is disposed; its connect continues, and a late success
  joins the pool (`SimpleConnectionPool.java:286-328`). **`Pool.size()` is an unsynchronized, non-volatile field**
  (`:245-247`) that counts connects in progress (`:591`), so it can't bound anything. Revision 3 doesn't use it.
- Timeouts:
  - checkout `connectionTimeout` 30 s (`PoolOptions.java:39-94`);
  - TCP connect 60 s (`core/…/net/ClientOptionsBase.java:37`);
  - no handshake timer *(T0)*;
  - `SslMode.PREFERRED` retries any failure once without TLS (`vsc/vertx-mysql-client/…/impl/MySQLConnectionFactory.java:71-72`).

| Option | Verdict |
|---|---|
| Native list; supplier; supplier + decorator in one pool | Rejected: no attribution or no per-member control; a failed member's idle connections keep being handed out |
| **Routing Pool with per-member delegates, a factory ledger and `RoutedConnection`** | **Recommended** |

## 5. The shared core

### 5.1 Components (package `com.flower.mysql.transactions.routing`; D1)

- **`Endpoint`**: host and port. No credentials anywhere.
- **`MemberGroup`**: one logical cluster's health in one JVM. Created by the caller and shared; not a static
  singleton.
- **`RoutedPool implements Pool`**: strategy, consistency, the caller's `PoolOptions` (`maxSize` is the budget *B*),
  connect options and handler. It creates delegates lazily, one per endpoint, through
  `ClientBuilder.pool(AttributingMySQLDriver)`.
- **`PhysicalLedger`**, one per `RoutedPool`, shared by its delegates' factories: permits, entries, deferred connects
  (§5.5).
- **`AttributingMySQLDriver extends MySQLDriver`**: its factory decorator registers each connect with the ledger and the
  `MemberGroup`, with its endpoint and epoch.
- **`RoutedConnection implements SqlConnection`**: forwards every method.
  - It wraps returned `Query`, `PreparedQuery` and `PreparedStatement` objects to observe each result
    (`vsc/…/Query.java:40-51`, `PreparedQuery.java:42-61`).
  - It multiplexes `closeHandler`, forwarding Ephemra's.
  - It tracks statements in flight.
  - It's unwrapped by `PhysicalConnections.close` and `GuardedTransactions.inTransaction`: the only changes to
    existing classes.
- **`MemberAffinity`** (`AFFINITY`): a home member shared by an executor's main and heartbeat pools. The two stay on
  one member, and the heartbeat pool keeps its own budget.

### 5.2 Checkout

At the request, the checkout records a **ticket**:
- the member chosen by the strategy (§6). Excluded members are never named, except D7's trial;
- that member's state epoch;
- under `AFFINITY`, the affinity's epoch;
- the consistency mode required at that moment;
- the single deadline: the caller's `connectionTimeout`, from the original request. D4's move happens within it.

Then, in this order:
1. **Acquire:** `delegate(member).getConnection()`.
2. **Prepare:** set the session's consistency mode if the ledger entry's recorded mode differs from the ticket's (one
   `SET SESSION wsrep_sync_wait = …`; §7). This is asynchronous, so anything may change meanwhile. A failed
   preparation closes the connection deliberately and counts as a failed checkout on that member.
3. **Validate, under the router lock:**
   - the deadline hasn't passed;
   - the member's state epoch **equals** the ticket's: excluded and readmitted since is a mismatch;
   - under `AFFINITY`, the affinity's epoch **equals** the ticket's. Matching the current home isn't enough: in
     A → B → A, the home is A again but the epoch has moved twice, and the connection was prepared for a policy that
     may no longer hold;
   - the mode required **now** equals the mode the connection was prepared in.
4. **Register the borrow** with those epochs, in the same critical section as step 3. A switch (§7.3) takes the same
   lock and increments the epoch, so every connection is either registered before the switch, and drained, or fails
   validation.
5. **Complete the caller's future** with the `RoutedConnection`, outside the lock.

If step 3 fails, the completion is **stale** (§5.6): it's disposed, and the caller never sees it. If the deadline
allows, the checkout restarts from the request with a fresh ticket. The loop is bounded by the deadline.

Pool-level `query`/`preparedQuery` choose their member when `execute` is called, then check out, execute and close
through the same path.

**The router never resends a statement.** The only retry is D4: a checkout whose attributed cause is a failed connect,
moved once to another healthy member before any SQL is sent, within the original deadline.

### 5.3 Failure detection and classification

Observed:
- connects, by the decorator;
- every statement's result, by `RoutedConnection` and the routed query objects, on all paths;
- unexpected closes of borrowed connections, by the `closeFuture`, matched against the ledger;
- probes.

| Member failure (towards exclusion) | Not a member failure (counted per member) |
|---|---|
| Connect refused, connect timed out, unknown host, TLS failure, by type *(T0)*. A connect's time starts when the ledger lets it begin, **not** while it's deferred for budget | SQL outcomes: 1213, 1205, 1020, 1062, 1452, 1305, conflicts, ownership loss, invalid records |
| Connection lost on a borrowed connection (`ClosedConnectionException`, "Connection is not active", "Pending requests failed to be sent", `IOException`), **confirmed by a probe** | **Deliberate closes**: the router's evictions and drain force-closes, and `PhysicalConnections.close` discards. The ledger marks them before closing, so their consequences, including the caller's in-flight statement failing, are never attributed to the member |
| `MySQLException` 1047 (not ready / non-Primary), 1053 (shutdown) | **Local saturation**: checkout timeouts, a full queue, connects deferred by the budget, and, D10, checkouts that waited on local saturation and then timed out |
| A failing probe: not Primary, not Synced, not ready, or timed out | 1045 and 1040 (D8). Suspected causal-wait timeouts: their own class (§7.4) |

### 5.4 Member states, epochs, probes, exclusion

- State per endpoint is immutable, behind an `AtomicReference`, changed by compare-and-set:
  `HEALTHY(e)` → `EXCLUDED(e+1, until, strike)` → `PROBING(e+1)` → `HEALTHY(e+2)`, or back to `EXCLUDED(strike+1)`.
- A report carries the epoch of its connection's checkout or its connect's start. An older epoch is counted and changes
  nothing, so stale failures can't undo a recovery. Concurrent failures: the first compare-and-set wins.
- **Cooldown:** *c₀* × *k*^strike, jittered, **capped at 5 minutes after the jitter** (D2). A member is never excluded
  for longer without a probe.
- **Probes:** **exactly one concurrent probe per member per `MemberGroup`**, recovery and confirmation probes alike; a
  second request joins the one in flight. It runs on a dedicated connection outside every budget (one per member per
  group, documented), bounded by D3's timeout. It reads `SELECT CONNECTION_ID()`, `wsrep_cluster_status`,
  `wsrep_local_state_comment`, `wsrep_ready` where present (a standalone server needs only reachability), the clock
  offset, and `Galera: yes/no` for §7. `Donor/Desynced` is unhealthy by explicit policy (D12).
- **All members excluded:** `NoHealthyMemberException` at once. D7's single trial checkout goes through the one probe
  slot.
- Nothing blocks an event loop: futures and compare-and-set only. The router lock guards bookkeeping, never I/O.

### 5.5 Connection budget: accounting at the physical factory

**Invariant:** for each `RoutedPool`, **live = reserved + open + closeFailed ≤ *B*** at every instant, where:
- *reserved* counts connects the factory has let begin and that haven't finished;
- *open* counts sockets that connected and whose `closeFuture` hasn't completed;
- *closeFailed* counts entries whose per-attempt client failed to close. Each keeps its permit, as its channels may
  still be open. It's terminal: never idle, borrowable or evicting (§5.7).

Probe connections are outside, one per member per group.

**Ledger** (one per routed pool, shared by the delegates' factory decorators; a lock around bookkeeping only):
- Entry states: `RESERVED` → `OPEN` → `CLOSED`, or `RESERVED` → `FAILED`; from `RESERVED` or `OPEN`, a failed
  client close leads to `CLOSE_FAILED`, which keeps the permit (§5.7). Each entry has an endpoint, the start epoch,
  the thread id (`CONNECTION_ID()`, read in the router's connect hook), and flags: `hookDone`, `borrowed`, `evicting`,
  `deliberate`.
- **`connect(options)`**, called by Vert.x for a delegate:
  - if live < *B*, reserve an entry and start the real connect;
  - otherwise append to a FIFO of **deferred connects** and trigger eviction.
- **Real connect fails** → `FAILED`, release the permit, start the next deferred connect.
- **Real connect succeeds** → check the shape (`SocketConnectionBase`), then `OPEN`, then add a listener to the
  channel's `closeFuture`. If the channel has already closed, Netty runs the listener at once.
- **`closeFuture` completes** → `CLOSED`, release the permit **exactly once** (a per-entry atomic flag), start the next
  deferred connect.
- **Deferred connects** are started in FIFO order as permits free up. One older than the caller's `connectionTimeout`
  is failed instead. Its waiter's timer, which starts at enqueue and so before the deferral, has already expired, so
  failing it only spares a useless connect. No new threshold.
- **Abandoned connects and late successes need no special case.** The permit stays held until the connect fails or the
  socket closes. A late success joins its delegate as an idle connection: still counted, and evictable.

**Idle, exactly:** an entry is idle when it's `OPEN`, `hookDone`, not `borrowed`, not `evicting`. `borrowed` is set at
hand-out, linking `RoutedConnection` → pooled → physical, and cleared when `RoutedConnection.close()` completes or the
socket closes. All checkouts, pool-level queries included, go through the router, so nothing else borrows.

**Eviction:** when deferred connects wait and some entry is idle, the ledger marks one `evicting` and `deliberate`, and
closes its socket directly (`physical.close(null, …)`, as `PhysicalConnections` does). Its `closeFuture` then releases
the permit, and Vert.x removes the slot as for any server-side close. The race with Vert.x handing that idle
connection to a waiter is excluded by two rules, under the router lock:
1. evict only from a delegate with **no router checkout in progress**, so it has no waiter an idle connection could be
   handed to;
2. start no checkout on a delegate while it has an `evicting` entry; such checkouts wait in the router queue. The check
   and the checkout's registration are one atomic ledger operation (`tryStartCheckout`), so no eviction can begin
   between them (Codex, stage 1 review).

Vert.x's own idle eviction closing the same socket concurrently is harmless: one `closeFuture`, one release.

**Router queue:** checkouts waiting for capacity are FIFO, bounded by `maxWaitQueueSize`, within the single deadline.
They fail with the same exceptions Vert.x raises.

**Proof sketch.** Permits are taken only in `connect`, under the ledger lock, when live < *B*. They're released only
on `FAILED` or `closeFuture`, exactly once per entry. Nothing else creates physical connections for the pool: delegates
use only the decorated factory, and probes have their own. So live ≤ *B* always, whatever the timeouts, cancellations
and delegate behaviour.

**Codex's sequence, *B* = 1:**

| Step | Live | What happens |
|---:|---:|---|
| 1 | 1 | Checkout → A; the factory reserves (A `RESERVED`) |
| 2 | 1 | The checkout times out; its waiter is disposed; A's connect continues |
| 3 | 1 | The router's checkout state for it ends; **the permit isn't released**, as it belongs to the entry |
| 4 | 1 | Checkout → B; Vert.x calls B's factory; live = 1 = *B*, so **deferred** |
| 5 | 1 | A connects → `OPEN`, idle in A's delegate |
| 6 | 0 → 1 | A has no router checkout in progress, so A is evicted (deliberate); its `closeFuture` releases; B's deferred connect reserves |

If A's connect had failed at step 5, its permit would release and B would proceed. If B's checkout deadline had passed
first, B's deferred connect would be failed once older than `connectionTimeout`. Live never exceeds 1.

**Successive failures:** an excluded member's idle entries are evicted at once. Its borrowed entries stay counted until
their sockets close, and the drain of §7.3 may close them, deliberately. *B* is never exceeded, however many members
fail.

### 5.6 Stale and late completions

A checkout completion that fails validation (§5.2 step 3) is disposed: returned to its delegate, or, if its member is
excluded or it came from a drained member, closed physically as deliberate. It's counted as `stale-checkout`. A
completion arriving after the caller's deadline is disposed the same way. Neither ever reaches a caller.

### 5.7 Establishment is bounded end to end

**The problem (Codex, *B* = 1):** member A accepts TCP but never completes the MySQL handshake. The checkout times
out, but the attempt keeps its permit, so a healthy member B can't connect. In `MySQLConnectionFactory.doConnect`, the
TCP connect (`client.connect`) and the MySQL startup that follows are separate steps
(`vsc/vertx-mysql-client/…/impl/MySQLConnectionFactory.java:95-140`). The TCP connect is bounded by Netty's connect
timeout (`core/…/net/impl/tcp/NetClientImpl.java:308-336`). The startup isn't bounded at all. `PREFERRED` runs
`doConnect` twice (`:71-72`). And the caller's connect handler may never hand the connection over (§4).

**Mechanism: one client per attempt, closed at a deadline.**
- The decorator creates a **fresh underlying `MySQLConnectionFactory` for each physical attempt**, through
  `super.createConnectionFactory`, with a copy of the transport options whose connect timeout is
  **min(configured, *E*)**. *E* is the establishment bound (D20). Each factory owns its own `NetClient`
  (`vsc/vertx-sql-client/…/impl/ConnectionFactoryBase.java:44-46`).
- **Why closing that client aborts any phase:**
  - it closes every channel in its `ConnectionGroup` (`core/…/net/impl/ConnectionGroup.java:101-106`). A channel joins
    the group at TCP connect, before the MySQL startup (`NetClientImpl.java:383`), so a stalled handshake or
    authentication, TLS included, fails at once;
  - the group is a Netty `DefaultChannelGroup` with **`stayClosed = true`** (`ConnectionGroup.java:35-36`): a channel
    that finishes its TCP connect after the close is closed as it's added;
  - a closed client refuses new connects (`NetClientImpl.java:218-219`), so `PREFERRED`'s second `doConnect` fails
    immediately;
  - the TCP phase itself ends within the connect timeout, which is at most *E*.
- **The attempt's lifecycle, under one timer started at reservation:**

| Phase | Ends by | On the deadline |
|---|---|---|
| `connect()` called synchronously | A synchronous exception is caught at once → `FAILED`, release, close the per-attempt client | — |
| TCP connect | Connect timeout ≤ *E* | — |
| MySQL startup: greeting, authentication, TLS, `PREFERRED` retry | Future completes | Close the per-attempt client → the future fails → `FAILED`, release |
| Router hook: `CONNECTION_ID()`, session mode, then the caller's connect handler until it returns the connection | `hookDone` | Close the socket (deliberate) → Vert.x fails the pending connect (`SqlConnectionPool.java:519-529`) → `closeFuture` → release |
| Open | — | None: the deadline is cancelled at `hookDone` |

- **The deadline never releases a permit** (Codex, revision 4 review). Its only action is to start the per-attempt
  client's shutdown. A reserved attempt's permit is released only when **both** of these hold:
  1. the underlying attempt's future has completed with a failure. It can't complete before its TCP connect has
     completed, since `doConnect` chains on it, so no connect of this attempt is still in flight;
  2. the per-attempt client's shutdown has completed. Every channel ever added to its group has then been closed:
     those present at the close by the group's close future, later ones on arrival (`stayClosed`).

  Once the future has failed, the attempt can't deliver a `Connection` to the pool, and no channel of it can carry a
  command. An open connection's permit is released only by its socket's `closeFuture`.
- **Measured (stage 1, E13 characterization, Vert.x 5.2.5 on loopback):** a `NetClient` closed right after
  `connect` delivered a **succeeded** connect future in 200 of 200 rounds, with a socket already closed. None failed,
  and the server saw every connection close. So it's the MySQL startup on that dead channel that fails the attempt,
  not the TCP future. Either way the permit waits for the attempt's future and the client's shutdown, and a success
  after the deadline is refused.
- **The deadline is absolute** (Codex, stage 1 reviews). *E* is measured on the monotonic clock from the moment the
  permit is **reserved**. Client creation and everything else before the connect count against it. The timer is
  scheduled for the time remaining, and no connect starts once *E* has passed. Accepting a connection and accepting
  the establishment step both check *E*, so a timer delivered late can't let a late connection through.
- **A failed step is final, and the step has exactly one outcome.** Success and failure of the establishment step are
  distinct end states. After a failure, `markHookDone` is refused, even while the socket's close is still pending, and
  the entry is never idle or borrowable. `markHookDone` claims the outcome under the ledger lock before the attempt
  decides, and `stepFailed` is refused while the claim is pending. So concurrent calls can't record both outcomes
  (Codex, third review).
- **Publishing the client and deciding to connect are one step.** After its client is published, an attempt either
  commits to connecting or is abandoned, because the factory aborted it or *E* had passed, all under one lock. Every
  abandonment records that the attempt has ended. An abort that arrives before any client exists records the end
  itself.
- **A failed or throwing client close keeps the permit.** Nothing else can show that the client's channels have
  closed, so the entry stays live, counted (`clientCloseFailures`) and reported. There's no retry (a retry policy would
  need approval). The entry moves to a distinct **close-failed** state. It's still counted live (live = reserved +
  open + close-failed), but it's never idle, borrowable or `evicting`, and it isn't part of the eviction demand. So
  a failed eviction can't block its member's checkouts or leave other permits unusable. The state is terminal: a
  connection that arrives later is closed and isn't counted open.
- **Client creation and factory close cooperate.** A close that arrives while an attempt is creating its client waits
  for the client to be published, then closes it. That client never connects.
- **Late success racing the deadline:** if the underlying future succeeds after the deadline started the shutdown, the
  decorator hands Vert.x a **failed** future, never the connection. It closes the socket deliberately, and releases on
  that `closeFuture` and the client's shutdown.
- **DNS resolution** isn't covered by the TCP connect timeout: a Vert.x resolver query has its own timeouts. So the
  router resolves each endpoint **outside** the attempt (at pool build, refreshed by the probe) and gives the attempt
  an IP address. An attempt then contains no DNS lookup.
  - Exception: with TLS hostname verification, the configured host name must reach the connect. There the attempt
    resolves the name itself, and its retention bound includes the resolver's query timeouts, recorded from the Vert.x
    options.
- **Retention bound:** *E* + client shutdown time, or *E* + resolver timeouts + shutdown time for hostname-verified
  TLS. Permits are never released before that, and never held beyond it.
- **The caller's deadline is preserved, never extended.**
  - D4's move to another member starts only if the remaining time is at least the clamped connect timeout (D16's
    value, no new threshold). Otherwise the checkout fails now with the standard checkout timeout, classified as local,
    not a member failure.
  - The moved attempt keeps its own *E*. If the caller's deadline ends first, the caller fails cleanly, and a later
    success joins the pool as idle.
  - "*E* < `connectionTimeout`" is a necessary condition only, not a guarantee of failover within one checkout.
- The per-attempt client stays attached to its ledger entry while the connection is open, and is closed after its
  `closeFuture`.
- **Resource cost:** the ledger counts per-attempt clients created, closed and live, and live must equal reserved plus
  open at rest. Codex measures heap and file descriptors per client, and cleanup after sustained churn.
- An attempt that ended by the deadline is a member failure, **establishment timeout**, attributed to its endpoint. It
  follows D10.
- **Permit retention is bounded:** every attempt's permit is released by *E* plus the time to close a socket,
  whatever the server does. A late success after the deadline can't happen: its channel is closed on arrival.
- **Healthy progress, *B* = 1:** A stalls. At *E* its client closes, its permit releases and A is excluded. B's
  deferred connect starts. The waiting checkout, or D4's move within the same deadline, then gets B. This requires
  *E* < the checkout's `connectionTimeout` (validated when the pool is built). Live never exceeds 1.
- **Cost:** one `NetClient` per physical connection. Connections are pooled and long-lived, so creation follows the
  connect rate. It's counted with the connects (§9.1), and Codex measures it.

## 6. Routing strategies

### 6.1 `AFFINITY`

- **Placement:** random among the healthy members with the fewest affinities in the group.
- **Switch:** on the home's exclusion, or an approved rebalance (D6, supported off).
- **Recovery:** the member gets new placements; existing affinities don't move back unless D6.
- Pool-level reads go to the home.

### 6.2 `RANDOM`, with two budget policies

Both pick uniformly among healthy members per checkout and per pool-level execution. They differ only when the chosen
member has no idle connection **and** live = *B*:

| Policy | Behaviour |
|---|---|
| `STRICT_RANDOM` | Keep the chosen member. Its connect is deferred; an idle connection elsewhere is evicted to free a permit |
| `REUSE_PREFERRED` | Choose again, uniformly, among healthy members that have an idle connection. With none, wait in the router queue, and take the first member whose connection comes back |

Reported separately, per member:
- connection establishments;
- physical evictions;
- statement prepares (the server's `Com_stmt_prepare`, and the router's count of prepared executions);
- checkout latency (request to hand-out) as a histogram;
- distribution of checkouts;
- `REUSE_PREFERRED`'s re-choices.

Main and heartbeat pools choose independently. No production default is implied by either policy.

### 6.3 Fixed control

Plain Vert.x pools built by the harness exactly as today (`FLOWER_DB_EXECUTOR_OFFSET`, creators by `id mod N`). No
router code. The harness instrumentation (§9) measures it too.

## 7. Consistency policies

### 7.1 The `wsrep_sync_wait` bitmask

MariaDB:
- 1: reads (`SELECT`, `SHOW`, `BEGIN`/`START TRANSACTION`)
- 2: `UPDATE`, `DELETE`
- 4: `INSERT`, `REPLACE`
- 8: `SHOW`, separately

Sources: [wsrep_sync_wait](https://mariadb.com/docs/all/ref/mdb/system-variables/wsrep_sync_wait/),
[Galera system variables](https://mariadb.com/docs/galera-cluster/reference/galera-cluster-system-variables.md).

Flower needs **7**:
- reads, locking reads and the guard's `BEGIN`: bit 1;
- the heartbeat `UPDATE`, fences, saves, releases, deletes: bit 2;
- submission, the Ephemra mark upsert, lock and resource inserts: bit 4.

1 alone misses chains 1 and 3–5.

Codex's T0 establishes, before anything is interpreted:
- prepared executions;
- standalone `UPDATE`/`DELETE`/`INSERT`/`REPLACE`;
- explicit transactions;
- the guard's multi-statement transactions;
- causal-wait timeout behaviour and its error;
- session state after connection reuse;
- visibility after acknowledged and after unknown commits.

The router sets the variable only on members its probe identified as Galera; elsewhere the policy is a no-op, and the
report says so.

### 7.2 `NATIVE`

Nothing is set. The server's global value is recorded and must be 0.

### 7.3 `ON_SWITCH` (`AFFINITY` only)

**State per affinity:** `STABLE(home, epoch)` or `SWITCHING(home, drainSet, epoch, barrier)`, changed under the router
lock. Each switch increments `epoch`.

**A switch from *m* to *n*** (cause: *m* excluded, or D6):
1. `home := n`, `drainSet := drainSet ∪ {m}`, `epoch += 1`. From now on, completions for *m* fail validation (§5.2,
   step 3): **a checkout in progress to *m* can never reach a caller**. The epoch check and the borrow's registration
   are atomic under the router lock. So every connection to *m* is either already registered as borrowed, and the drain
   covers it, or disposed as stale. There's no third case.
2. **Causal window:** every connection handed out on *n* is in mode 7, set at connect or at checkout with one
   `SET SESSION wsrep_sync_wait = 7` when its mode differs (tracked per ledger entry). Checkouts don't wait.
3. **Drain:** the window stays open while any connection to a member in `drainSet` is borrowed by this affinity's
   pools, **or has a checkout in progress**. Borrows are exact (§5.5). Nothing assumes a failed member can't commit:
   another connection to it may well be able to.
4. **Bounded drain:** after *T_d* (D5), remaining connections to `drainSet` members are closed physically and
   deliberately. Statements in flight on them become **in-doubt**, below.
5. **Barrier:** once nothing of `drainSet` is borrowed or checking out, one causal statement runs on *n*, tagged with
   `epoch`.
   - **Success with the same epoch:** the window closes, `drainSet` empties, `STABLE`. Connections revert to mode 0
     lazily, at their next checkout.
   - **A second switch during the barrier** (*n* fails: *n* → *p*): step 1 again, with `drainSet ∪ {n}`. The running
     barrier's result has an old epoch and is ignored. The window continues on *p*, and a new barrier runs once *p*'s
     drain condition holds.
   - **Barrier fails or times out (D5):**
     - if the failure is a member failure (§5.3), *n* is excluded and that's a second switch;
     - otherwise, **the window stays open**, still correct and only costlier, and the barrier is retried under *n*'s
       probe cooldown. The window never closes without a successful barrier of the current epoch.

**Why this is correct (to be confirmed by T0 and the failure runs).** A client issues an operation that depends on a
commit only after that commit's acknowledgement. An acknowledged commit already has its place in the total order. So a
causal check on *n* that begins after the acknowledgement waits until *n* has applied it. During the window every
statement on *n* is checked. After the drain, no connection to a `drainSet` member is usable by this affinity. The
barrier makes *n* apply everything acknowledged before it, so native mode afterwards sees it.

**Commits whose outcome is unknown.** A physical close doesn't prove that a `COMMIT` already sent won't succeed: the
server may read it from its buffer after the client has gone. The design doesn't try to prove it:
- **In-doubt tracking:** `RoutedConnection` records any connection that failed, or was force-closed, with a statement
  outstanding: endpoint, thread id, time, and whether the outstanding statement could commit (a transaction epilogue,
  or an autocommit write).
- **Nothing depends on an in-doubt commit as committed,** by the callers' existing rules (§8). So the window's
  correctness doesn't wait for them.
- **Session identity.** The ledger entry records, at connect:
  - the member's endpoint;
  - the thread id (`CONNECTION_ID()`);
  - the socket's local address and port.

  A session is that tuple. `PROCESSLIST.HOST` carries the client's address and port, and both are matched with the id.
  Recorded as context only, never as evidence: the Galera node UUID (`wsrep_gcomm_uuid`) and `NOW() - Uptime`. The
  latter moves with clock corrections such as NTP steps (Codex), so it can't show a restart.

  A collision, where a restarted server reuses the id and the OS reuses the client port, can only make the session
  look *present*. That errs towards unresolved, never towards a wrong resolution.
- **Resolution: "the original session can't submit further work".** It needs positive evidence. Failing to reach the
  member proves nothing. Any one of these is enough:
  1. **Session gone:** a probe of the same endpoint finds no `PROCESSLIST` row with that thread id and that client
     address and port. This also covers restarts: a restarted server has no such session. No start-time estimate is
     used as evidence.
  2. **Excluded from the Primary component, seen from inside it:** a member that reports `Primary` and `Synced`
     presents a view that doesn't contain the in-doubt member's node UUID (`wsrep_incoming_addresses`, and
     `mysql.wsrep_cluster_members` where available *(T0)*). Its `wsrep_cluster_conf_id` must be newer than the one
     recorded the last time the in-doubt member was seen healthy. Under Galera's virtual synchrony, whatever the
     excluded member replicated in the old view was delivered to the members installing the new one. Outside the
     Primary component it can't commit. The in-doubt member's own report of non-Primary isn't enough: everyone may
     have lost quorum.

  `KILL` is never used (D17: disabled).
- **Resolution doesn't decide the outcome.** It only makes the next causal read conclusive. After resolution, a causal
  read on a `Primary`, `Synced` member establishes the application's outcome: the record exists, or it doesn't.
- **Associating an operation with its in-doubt entry, without changing any exception type.** `RoutedConnection` records
  the entry in its failure callback **before** the failure reaches the caller. So every entry for an operation exists
  by the time the caller sees the failure. Reconciliation therefore asks by time, not by identity:
  `awaitResolvedBefore(pool, t)`, with *t* the moment the caller observed its failure, waits until every in-doubt entry
  of that routed pool created at or before *t* is resolved, within the caller's deadline (D18). This catches the
  caller's own entry without identifying it. Unrelated entries can only make it wait longer, never wrongly conclude.
  Identity matching isn't possible: `ClosedConnectionException.INSTANCE` is shared by every connection.
- **Harness-only at first (Q3, Codex).** Production reconciliation stays correct without it: unknown outcomes are never
  replayed; creators' callers retry with the same FlowId, so a duplicate fails on the key; saves and releases are
  conditional. The router offers `awaitResolvedBefore` and a causal read to the soak; production call sites don't
  change.

### 7.4 `CAUSAL`

`SET SESSION wsrep_sync_wait = 7` once per physical connection, at connect, before the caller's handler. Every routed
connection of the pool, the heartbeat pool's included. Expected costs, as hypotheses:
- a group round trip plus the member's apply queue on each checked statement, largest under flow control;
- heartbeats waiting in causal checks may lose nodes, which is why Ephemra's README says 0.

**Causal-wait timeouts are not identified by error code alone.** An event is *suspected causal-wait timeout* when:
- the connection is in mode 7;
- the error is the class T0 establishes;
- the statement's elapsed time is at least the member's recorded `repl.causal_read_timeout` minus a small margin;
- and, where T0 shows the server exposes one, a matching counter or log entry.

Otherwise it's lock contention when elapsed ≈ `innodb_lock_wait_timeout`, and inconclusive beyond that. The selective
variant that exempts stale-tolerant reads is deferred (D11).

### 7.5 Independently selectable arms

| Routing | `NATIVE` | `CAUSAL` | `ON_SWITCH` |
|---|---|---|---|
| Fixed | Yes (control) | Yes | — |
| `AFFINITY` | Yes | Yes | Yes |
| `RANDOM`: `STRICT_RANDOM`, `REUSE_PREFERRED` | Yes | Yes | — |

Combinations marked — are refused before anything connects. Interleaved and contiguous pick-up are both selectable in
every arm (§10).

## 8. Correctness guarantees

- **Pinned transactions:** each transaction runs on one `RoutedConnection` over one physical connection.
- **No blind replay:** the router resends nothing. Unknown outcomes are raised as today. The store never replays one
  (`MySqlFlowStore.java:340-341, 515-517`). Acquisition releases its token instead (`ClusterExecutor.java:2143-2146`),
  and releases are generation-conditional (`MySqlFLockerEngine.java:227-229`).
- **Never a stale connection:** checkouts are validated at hand-out (§5.2, §5.6), and connections from drained members
  never reach callers (§7.3).
- **In-doubt commits stay unknown until resolved** (§7.3). Reconciliation reads are causal and wait for resolution.
  Under `NATIVE` that's the caller's concern, and chain 6 is measured.
- **The budget bound** (§5.5) holds always.
- **Endpoint failover is not executor membership recovery.** A node whose deadline passes during detection is lost, and
  the executor recovers through Ephemra (`ClusterExecutor.java:630-645, 676-689`). Routing makes sure it lands on a
  healthy member.
- **Safety under test:** no duplicate completions, no unexplained replays, no leaks, in every arm. A safety loss in any
  arm is a production defect for separate review.

## 9. Instrumentation

### 9.1 Router diagnostics (`MemberGroupObserver`, `host:port`, no credentials)

Per member and interval:
- checkouts, with checkout latency histograms;
- live, reserved, open, borrowed and idle, current and peak;
- deferred connects;
- connects by outcome;
- evictions, deliberate closes, stale checkouts;
- prepares;
- statement failures by class and code;
- causal-mode changes;
- suspected causal-wait timeouts;
- probes;
- state transitions with epoch and cause;
- stale reports ignored;
- in-doubt entries opened and resolved, with how;
- `awaitResolvedBefore` calls, their waits, and how many of the entries waited for belonged to other operations
  (Codex: the cost of pool-wide waiting);
- per-attempt clients created, closed and live;
- `NoHealthyMemberException`s;
- `REUSE_PREFERRED` re-choices.

Per switch: from and to, cause, epoch, window and drain durations, force-closes, barrier attempts and duration. Plus a
snapshot on demand.

### 9.2 Classifying each predicted failure

For each event below, the harness records:
- the **original endpoint**, from the router's per-connection record or the fixed pool's endpoint;
- the event time (UTC and monotonic);
- the failed statement's **expected** values, where known:
  - ownership: lock and generation, from `OwnershipLostException`;
  - heartbeat: the node instance;
  - conflict: the expected version, **only with D19**; `FlowWriteConflictException` doesn't carry it;
- the original member's applied position (`wsrep_last_committed`) and `@@gtid_current_pos`, read through a fresh native
  connection to that member **immediately** after the event;
- then, through a dedicated causal connection (mode 7), the **diagnostic endpoint** and read time, and the current
  values: record version, resource lock and generation, the node row and its `heartbeat_version`, `executor_node`;
- the visibility lag measured at that time (§9.3).

| Class | Rule |
|---|---|
| **Confirmed lag-induced** | **Both** of: (a) the causal read shows exactly the state the statement expected, identified by the record's own values: same lock and generation; same node instance and `heartbeat_version`, with no voter delete recorded; same version, with D19. (b) **Evidence about that record or its transaction** that the original member lacked it when the statement failed, either: a native read **of that row** on the original member, with its time, showing the state before the dependency (row absent; resource not held by that lock and generation; older version); or, in forensic mode (D21), the dependency transaction's GTID, captured at its commit, being later than the failing connection's own applied position, read on that connection right after the failure |
| **Confirmed genuine** | The causal read shows a different state, **and** the change is attributable to an event recorded before the failure: a voter delete, another executor's acquisition, a cleanup or an injected fault |
| **Inconclusive** | Anything else, including: expected values unknown; the native row read already shows the dependency, because apply caught up first; the state changed after the event; the reads disagree; a member unreachable; only member-wide positions available |

**Member-wide positions never confirm anything.** `wsrep_last_committed` or `@@gtid_current_pos` advancing between
the failure and the diagnostic read shows the member applied *something*, not that it lacked *this* record. They're
recorded as context only. No failure is classified by construction. A healthy-run save conflict without D19's expected
version is inconclusive unless the ownership evidence confirms it. A lag-induced failure that then causes genuine ones
is classified once, as its first cause.

The native row read is taken on a fresh connection to the original member, as soon as the event arrives. The delay
between the failure and the read is recorded with it. Forensic mode (D21) adds a statement after each commit, so it
perturbs throughput and runs separately from performance arms.

Events covered:
- heartbeat `NOT_FOUND` / `EXPIRED_WHILE_HEALTHY`;
- `OwnershipLost`;
- `FlowWriteEvent` `CONFLICT`;
- acquisition `LOCK_GONE`;
- `Release` `NOTHING_TO_RELEASE` after a finish, with the time until a sweep frees it;
- creation committed, then an existence check that found nothing.

Plus the existing counters: duplicate completions, replays and whether they're attributable, unknown outcomes, with
in-doubt resolutions.

### 9.3 Replication lag

- A **visibility probe** every second: a marker row written through each member, polled natively on every other member
  until visible or until a bound. That gives visibility lag per member pair as a distribution.
- Each member's clock offset, `wsrep_sync_wait`, `repl.causal_read_timeout`, `gcs.fc_limit`, `innodb_lock_wait_timeout`
  and state, recorded.
- Codex's member telemetry alongside.

## 10. Benchmark and soak configuration

| Variable | Values | Default |
|---|---|---|
| `FLOWER_DB_ROUTING` | `fixed`, `affinity`, `random` | `fixed` (the control, today's behaviour) |
| `FLOWER_DB_RANDOM_POLICY` | `strict_random`, `reuse_preferred` | Required when routing is `random` |
| `FLOWER_DB_CONSISTENCY` | `native`, `causal`, `on_switch` | `native` |

- Combinations follow §7.5. Invalid ones are refused before anything connects.
- Each approved threshold gets its own variable, recorded in the settings and report with the rest.
- Partitioning: `FLOWER_BENCHMARK_PARTITION` exists; `FLOWER_SOAK_PARTITION` is added (D15).

Harness changes implied (implementation scope):
- **Wiring:** one `MemberGroup` per JVM. Under `AFFINITY`, one affinity per executor (main and heartbeat pools) and per
  creator.
- **The soak's child JVM** has its own group (Q4).
- **Creators under routing, and `SoakCreations.Exists`.** Today it returns a boolean and throws when the database
  doesn't answer (`flower-cluster/src/test/java/com/flower/cluster/SoakCreations.java:34-37`). A throw leads to
  "ask again", never to a re-creation (`:116-121`).
  - Under routing it becomes a tri-state `PRESENT` / `ABSENT` / `INCONCLUSIVE`. `recordExists` first calls
    `awaitResolvedBefore(creatorPool, failureObservedAt)`, then reads causally on a `Primary`, `Synced` member:
    - `PRESENT` or `ABSENT` only if every in-doubt entry was resolved and the causal read answered;
    - otherwise `INCONCLUSIVE`.
  - **`INCONCLUSIVE` takes exactly the "database didn't answer" path:** ask again after the delay. It never re-creates,
    and it doesn't count towards the 120 attempts, which are defined as "each known not to have stored the Flow".
  - **Only `ABSENT` can lead to a re-creation**, with the same FlowId, and only if the ledger has never seen the Flow
    run. `recreation-prevented` is unchanged.
  - The "ask again" loop gets the bound it lacks today: when submissions stop and the drain ends, a still-inconclusive
    creation is recorded as `creation-unresolved` and left outstanding.
  - The accounting check becomes **UNVERIFIED** if any creation is unresolved at the end: never PASS, and not FAIL on
    that ground alone.
  - The fixed control keeps the boolean path and the own-endpoint rule.
  - Per-endpoint columns come from the router.
- **Failure and recovery runs** go in the soak; the benchmark keeps failing on a failed submission (D15).

Existing controls: the physical three-member measurements in `flower-cluster/docs/hp-elitedesk-mariadb-galera.md`
(Transitions/s: 100 requested → 299.6 on all three configurations; 200 → 599.1 standalone, 598.6 interleaved, 598.7
contiguous; 300 → 898.4, 646.8, 653.2; standalone plateau ≈ 2,210). Codex reruns matched controls where conditions
differ.

## 11. Placement

**A new package in flower-mysql-transactions (D1).** All five modules depend on it, and it depends only on Vert.x. It
holds the two classes that unwrap `RoutedConnection`. No other module changes.

## 12. Compatibility and dependencies

- Opt-in. Single-endpoint and caller-provided pools are unchanged.
- No production default, pick-up algorithm, retry policy or Ephemra timing changes.
- `SqlTemplate` (which casts to `SqlClientInternal`, `vsc/vertx-sql-client-templates/…/SqlTemplate.java:54,67`) isn't
  supported, and production doesn't use it.
- **Internal Vert.x dependencies:** `SocketConnectionBase.socket()`, `NetSocketInternal`, the Netty channel
  `closeFuture`. These add to `PhysicalConnections`' existing ones, are pinned to 5.2.5, and are checked by a unit test
  that fails if the shape changes.

## 13. Validation

### 13.1 Deterministic unit tests (mine: JDK 17, no database)

Fake decorated factory and delegates scripted per endpoint; injected clock and scheduler; seeded randomness. Connect,
close and checkout completions are driven step by step, so races are reproduced exactly.

**Budget regressions** (§5.5):

| # | Sequence | Expected |
|---|---|---|
| B1 | Codex's sequence, *B* = 1 | Live ≤ 1 throughout; B's connect deferred until A's deliberate eviction |
| B2 | Same, A's late connect fails | Permit released at the failure; B proceeds |
| B3 | Same, B's deadline passes while deferred | B's deferred connect is failed once older than `connectionTimeout`; live ≤ 1 |
| B4 | A late success when A's delegate has a waiter | Handed to that waiter; no eviction from a delegate with a checkout in progress |
| B5 | Eviction racing Vert.x's idle eviction | One `closeFuture`, one release |
| B6 | `closeFuture` already completed when the listener is added | Released once, at once |
| B7 | Borrowed connection's socket closed by the server | Released; the borrow cleared; a member failure only after a probe |
| B8 | `PhysicalConnections.close` of a borrowed connection | Deliberate: released, not a member failure |
| B9 | Successive exclusion of every member, with borrowed, idle, reserved and deferred entries | Live ≤ *B* at every step; borrows ≤ *B* |
| B10 | Property test: random interleavings of checkouts, returns, timeouts, connect outcomes, evictions, closes and exclusions | Invariant holds; every permit released exactly once; no deadlock while any borrow is returned |
| B11 | A connection of unexpected shape from the factory | Refused, closed, reported |

**Switch and checkout regressions** (§5.2, §5.6, §7.3):

| # | Sequence | Expected |
|---|---|---|
| S1 | Checkout to *m* in progress when the affinity switches; it completes after the barrier | Disposed as stale, never handed out; re-issued on *n* within the deadline |
| S2 | Same, completing during the window | Disposed; the drain waited for it |
| S3 | Epoch check and borrow registration racing a switch | Each connection either borrowed before the switch, and drained, or disposed |
| S4 | A second switch during the barrier | Old barrier result ignored; `drainSet` grows; a new barrier on *p* |
| S5 | Barrier fails with a member failure | *n* excluded; switch to the next |
| S6 | Barrier times out, member healthy | Window stays open; retried; closes only on a successful barrier of the current epoch |
| S7 | Drain timeout with a connection in the epilogue | Force-closed, deliberate; entry in-doubt; window closes after the barrier |
| S8 | In-doubt resolution: session gone (id plus client address and port), instance restarted, excluded from a Primary member's newer view | `awaitResolvedBefore` completes; before it, reconciliation is `INCONCLUSIVE` |
| S9 | Lazy revert | A connection in mode 7 gets one `SET SESSION … = 0` at its next checkout after the window; none otherwise |
| S10 | Member unreachable, or reporting non-Primary itself, with no Primary member's view excluding it | **Not** resolved |
| S11 | Same thread id after a restart; same thread id from another client port | Neither matches the in-doubt session |
| S12 | An unrelated in-doubt entry on the same pool, opened before the caller's failure | Waits for it too; never concludes early |

**Checkout order** (§5.2):

| # | Sequence | Expected |
|---|---|---|
| C1 | The affinity switches while the session preparation (`SET SESSION`) is in flight | Validation fails on the epoch; disposed; re-issued under the new epoch |
| C2 | A → B → A while the original checkout to A is outstanding | Affinity epoch differs, though the home is A again: disposed |
| C3 | The `ON_SWITCH` window opens or closes during preparation | Mode mismatch at validation: disposed or re-prepared within the deadline |
| C4 | Member excluded and readmitted during acquisition | Member epoch mismatch: disposed |
| C5 | Session preparation fails | Deliberate close; counted on that member; re-issued within the deadline |
| C6 | Validation succeeds, then a switch is requested before the caller's future runs | The borrow was registered first, so the switch drains it |

**Establishment bound** (§5.7):

| # | Sequence | Expected |
|---|---|---|
| E1 | Codex's case, *B* = 1: A accepts TCP, never sends the greeting; B healthy | At *E*, A's client closes, permit released, A excluded; B connects; a checkout within its deadline gets B; live ≤ 1 throughout |
| E2 | Greeting sent, authentication never answered | Same as E1 |
| E3 | `PREFERRED`: TLS attempt fails, plain attempt stalls | One deadline over both attempts; the second is aborted by the client's close |
| E4 | TCP connect completes just after the deadline's close | Channel closed on arrival (`stayClosed`); no late success; released once |
| E5 | TCP black hole (no SYN-ACK) | Ends by the clamped connect timeout ≤ *E* |
| E6 | `connect()` throws synchronously | `FAILED`, released, client closed, attributed to its endpoint |
| E7 | The underlying factory returns an already-failed future (e.g. bad SSL mode) | `FAILED`, released; a configuration failure (D8-like), not an exclusion |
| E8 | The router hook's `CONNECTION_ID()` or `SET SESSION` fails | Deliberate close; released via `closeFuture`; counted as an establishment failure |
| E9 | The caller's connect handler never returns the connection | At *E*, socket closed; Vert.x fails the pending connect; released |
| E10 | Property test: establishment outcomes and phase stalls mixed with B1–B10's events | Live ≤ *B*; every permit released by *E* + close time; a healthy member's checkout proceeds once a permit frees |
| E11 | Deadline fires; the client's shutdown is still completing | Permit still held until both the attempt's future has failed **and** the shutdown has completed |
| E12 | Deadline fires; the attempt's future then **succeeds** | Vert.x gets a failed future; socket closed deliberately; released on `closeFuture` and shutdown; never handed to the pool |
| E13 | TCP connect completes after the client's close | Channel closed on arrival; the future fails; released once, after both conditions |
| E14 | `PREFERRED` fallback started just before the deadline | Refused by the closed client, or aborted in the group; one release |
| E15 | Endpoint given as a host name | Resolved outside the attempt; the attempt connects to an IP; with hostname-verified TLS, the resolver's timeouts enter the bound, as recorded |
| E16 | D4's move with remaining time below the clamped connect timeout | Fails at once with the standard checkout timeout, classified local; no move started |
| E17 | D4's move started; the caller's deadline ends before the new connect completes | The caller fails at its original deadline; the connect continues under its own *E*; a late success joins the pool as idle |
| E18 | Repeated churn: many connects, failures, evictions and closes | Per-attempt clients live = reserved + open + closeFailed at rest; all others closed |

Tests E1, E2 and E13 also run against an in-process TCP stub (accepts and never greets; greets and stalls) with a real
Vert.x `NetClient` and a short *E*, with no database. The rest use the scripted fake factory.

**Also:**
- attribution under out-of-order concurrent connects;
- the §5.3 classification table, row by row, on each statement path;
- probe confirmation;
- epochs and concurrent failures;
- cooldown and the 5-minute cap after jitter;
- one probe per member;
- all members down and D7;
- `AFFINITY` placement, and main plus heartbeat on one member;
- `STRICT_RANDOM` uniformity, and `REUSE_PREFERRED` re-choice and queueing;
- `CAUSAL` set before the caller's handler, and a no-op on non-Galera members;
- `RoutedConnection`: `PhysicalConnections`, `inTransaction`, guarded transactions and discard, Ephemra's
  `closeHandler`, prepared statements, mapping and collecting;
- invalid arms refused;
- no credentials in any output.

### 13.2 Integration and benchmark plan (Codex: order and repetitions)

**T0, before any routing result is interpreted:**
- the `wsrep_sync_wait` behaviours of §7.1;
- exception classes: refused, filtered, unknown host, TLS mismatch, no greeting, 1040 before the greeting, 1045;
- 1047 on a non-Primary member;
- `PROCESSLIST` for a session whose `COMMIT` is in flight, and its `HOST` format (client address and port);
- whether an in-flight `COMMIT` can succeed after the client's close, and when the session leaves `PROCESSLIST`;
- on a surviving Primary member after one member is isolated: `wsrep_incoming_addresses`, `wsrep_cluster_conf_id`,
  `mysql.wsrep_cluster_members`; and each member's `wsrep_gcomm_uuid`;
- for forensic mode (D21): `WSREP_LAST_WRITTEN_GTID()` and the GTID positions on 11.4 with the lab's GTID settings;
- establishment: a server that accepts TCP and never greets; one that greets and never answers authentication; the
  per-attempt client's close aborting each;
- `closeFuture` after server-side close, client close and eviction.

**Arms:** all of §7.5, interleaved and contiguous.

**Conditions:**
- 100, 200 and 300 Flows/s, and uncapped;
- induced replication lag: suggested, throttling one member's storage or CPU with `gcs.fc_limit` raised; not
  `wsrep_desync`, which is excluded as `Donor/Desynced` (D12);
- member failure and recovery: stop, silent drop, socket cut, lost commit acknowledgement, isolation (non-Primary),
  quorum loss, all down, stop and rejoin.

**Every run:**
- throughput, first-step p99, backlog, lost acquisition attempts;
- §9.2's three-way counts per failure mode;
- visibility lag;
- per member: establishments, evictions, prepares, checkout latency and distribution;
- live peak against *B*;
- causal waits and suspected timeouts;
- switch, window, drain and barrier times;
- in-doubt entries and their resolution;
- detection and recovery times;
- correctness: no duplicate completions, replays attributable, all Flows complete, clean leaks.

## 14. Decisions requiring approval (values are proposals; Codex's position in brackets)

| # | Decision | Proposal |
|---|---|---|
| D1 | Module | New package in flower-mysql-transactions [support] |
| D2 | Cooldown | *c₀* 5 s, ×2, ±20% jitter, **5 min cap after jitter** [support, cap after jitter] |
| D3 | Probe timeout; background probing | 2 s; background off, experimental [support experimentally] |
| D4 | Move a checkout after an attributed connect failure | Once, before any SQL, **within the original deadline**, only if the remaining time ≥ the clamped connect timeout; otherwise fail cleanly [support, within the deadline] |
| D5 | `ON_SWITCH` drain timeout *T_d*; barrier timeout | 10 s; 5 s, experimental [support experimentally, subject to §7.3] |
| D6 | Rebalance onto recovered members | Supported, off [support] |
| D7 | All members down | Fail fast; one trial checkout through the single probe slot [support, one concurrent probe] |
| D8 | 1045, 1040 | Don't exclude [support] |
| D9 | `RoutedConnection`, factory ledger, the two unwrap changes, the internal `closeFuture` dependency | Yes [was conditional on the budget proof: §5.5] |
| D10 | Exclusion triggers | Attributed connect failure, failed probe, probe-confirmed connection loss; deliberate closes and local saturation excluded [support, with those distinctions] |
| D11 | Selective causal variant | Deferred [defer] |
| D12 | `Donor/Desynced` | Unhealthy, as an explicit policy [support as explicit policy] |
| D13 | `RANDOM` budget policy | Both `STRICT_RANDOM` and `REUSE_PREFERRED`, selectable, no default [revised as asked] |
| D14 | Fixed + causal arm | Yes [support] |
| D15 | Failure runs in the soak; `FLOWER_SOAK_PARTITION` | Yes [support] |
| D16 | Connect timeout and SSL mode for routed pools in the harness | 2 s, explicit mode; experimental; production defaults unchanged [support experimentally] |
| D17 | `KILL` of an in-doubt session | **Disabled**: no session termination in routing [leave disabled] |
| D18 | Bound on `awaitResolvedBefore` | The caller's existing deadline; unresolved means `INCONCLUSIVE` [support, explicit inconclusive] |
| D19 | Additive field: the expected version on `FlowWriteConflictException` / `FlowWriteEvent` | Yes, additive, compatible [support] |
| D20 | Establishment bound *E*; connect timeout clamped to ≤ *E*; *E* < `connectionTimeout` required | *E* = 5 s for the experiments (with D16's 2 s connect timeout) |
| D21 | Forensic mode: capture each commit's GTID (`WSREP_LAST_WRITTEN_GTID()`), and the failing connection's applied position after a failure *(T0: availability on 11.4)* | Harness-only, opt-in, separate from performance runs |
| D22 | Soak: tri-state existence, `creation-unresolved`, accounting UNVERIFIED when unresolved | Yes, under routing only; the fixed control unchanged |

## 15. Codex's review of revision 2, and where it's answered

| Finding | Answer |
|---|---|
| 1. Budget unproven; `size()` unsynchronized; cancelled waiters' connects continue | §5.5: a ledger at the factory, permits from reservation to `closeFuture`, deferral instead of over-connecting, exact idle tracking, race-free eviction rules, proof sketch, Codex's sequence traced; regressions B1–B11. `size()` unused |
| 2. `ON_SWITCH`: checkouts in progress, nested switches, barrier failure, unknown commits | §5.2 validation at hand-out; §5.6 stale disposal; §7.3 epochs, nested switch, barrier failure keeps the window, in-doubt tracking and resolution, reconciliation inconclusive until resolved; regressions S1–S9 |
| 3. Three-way classification with full evidence | §9.2: confirmed lag-induced, confirmed genuine, inconclusive; endpoints, times, expected and observed versions and generations, positions; nothing by construction; D19 |
| 4. `RANDOM` churn | §6.2: `STRICT_RANDOM` and `REUSE_PREFERRED`, with establishments, evictions, prepares, checkout latency and distribution reported separately |
| 5. Consistency validation | §7.1 T0 list; §7.4 causal-wait timeouts identified by mode, class, elapsed time and server evidence, never code alone |
| 6. Matrix | §7.5 and §10, independently selectable, both partitionings |
| 7. Decisions | §14, with Codex's positions |

### 15.2 Codex's review of revision 3

| Finding | Answer |
|---|---|
| 1. Establishment can hold a permit forever (accepted TCP, no handshake), blocking failover | §5.7: one client per attempt, closed at *E*. That aborts TCP, startup, authentication, TLS and the `PREFERRED` retry (`stayClosed` group, closed client refuses connects). The connect timeout is clamped to *E*. Synchronous exceptions, failed initialization and a handler that never returns are bounded. A healthy member proceeds within the checkout deadline. Regressions E1–E10 |
| 2. Checkout order | §5.2: acquire → prepare → validate (member epoch, affinity epoch, required mode, deadline) → register atomically → complete. Epoch equality, not the current home. Regressions C1–C6, including a switch during preparation and A → B → A |
| 3. In-doubt resolution | §7.3: unreachability proves nothing. The evidence is a Primary, Synced member's newer view without the node; or session gone, matched by instance, thread id and client address and port; or the instance restarted. Resolution only makes the next causal read conclusive. Association by time, `awaitResolvedBefore`, with no exception changes. The soak's tri-state `Exists`: `INCONCLUSIVE` follows the "didn't answer" path and never re-creates (§10). `KILL` disabled. Regressions S8, S10–S12 |
| 4. Lag attribution | §9.2: confirmed lag-induced needs the causal read's matching record values **and** evidence about that record or transaction (a native row read on the original member, or forensic GTIDs, D21). Member-wide positions are context only |

### 15.3 Codex's review of revision 4 (conditional GO for stage 1)

| Finding | Answer |
|---|---|
| 1. The deadline must not release a permit while the connection can still become usable; keep the caller's deadline; DNS, TLS fallback, late TCP; `NetClient` cost | §5.7: release needs a failed attempt future **and** a completed client shutdown; late successes refused; DNS resolved outside the attempt; D4 moves only with enough time left, never extending the deadline; client counts. Regressions E11–E18 |
| 2. Checkout order | Accepted; validation and registration atomic with switches (§5.2) |
| 3. `NOW() - Uptime` isn't evidence | §7.3: removed as evidence. Session gone covers restarts; a Primary-view exclusion stays. Both subject to T0 on MariaDB Galera and PXC. `awaitResolvedBefore` cost instrumented (§9.1) |
| 4. Lag classification | Accepted; forensic mode separate from performance; concurrent changes → inconclusive |

**Codex's positions on the open questions** (recorded): Q1 stays a separate investigation. Q2 and Q4 are acceptable
for the first implementation. Q3 is harness-only at first, and production reconciliation is correct without it (§7.3).
Q5 and Q6 await measurements.

## 16. Open questions

- **Q1:** riding through a Galera membership change (`evs.suspect_timeout` + view change vs Ephemra's validity). This is
  database configuration or a production default, outside this design; the isolation runs give the evidence.
- **Q2:** placement across JVMs is random; balancing is per JVM.
- **Q3:** should reconciliation get a public `causalRead` / `awaitResolved` helper for applications, or is it
  harness-only at first?
- **Q4:** the soak's per-process health (coordinator and child). Acceptable?
- **Q5:** if `CAUSAL` wins, Ephemra's README guidance changes.
- **Q6:** the production default strategy, policy and consistency, once the evidence is in.

## 17. Implementation stages (after approval)

Each stage is independently reviewable, ends with its unit tests passing on JDK 17, and changes no production behaviour
for callers who don't opt in.

| Stage | Content | Unit tests | Codex |
|---|---|---|---|
| 1 | `PhysicalLedger`, the per-attempt establishment bound, `AttributingMySQLDriver` | B1–B11, E1–E18 | Review; T0 establishment and `closeFuture` facts |
| 2 | `MemberGroup`: states, epochs, probes, cooldown, classification | §5.3–§5.4 cases | Review; T0 exception classes, 1047 |
| 3 | `RoutedPool` and `RoutedConnection`; checkout order; `RANDOM` (both policies) and `AFFINITY` with `NATIVE`; the unwrap changes in `PhysicalConnections` and `GuardedTransactions` | C1–C6, routing and wrapper cases | Review; first matched performance arms |
| 4 | Consistency: `CAUSAL`, `ON_SWITCH` with drain, barrier and in-doubt tracking; `awaitResolvedBefore` | S1–S12 | Review; T0 `wsrep_sync_wait` and in-doubt facts |
| 5 | Diagnostics (§9.1); D19's additive field | Observer cases; no credentials | Review |
| 6 | Harness: variables, wiring, the soak's tri-state existence, §9.2 classification, visibility probe, forensic mode, `FLOWER_SOAK_PARTITION` | Harness unit tests | The full matrix |
