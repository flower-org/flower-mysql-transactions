package com.flower.mysql.transactions.routing;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;

/**
 * The physical connection budget of one routed pool, over all its members: every connect takes a permit before it
 * begins, and gives it back exactly once, when the attempt has failed for good or its socket has closed. So
 *
 * <pre>live = reserved + open &lt;= budget</pre>
 *
 * at every instant, whatever times out, is cancelled or completes late: an abandoned connect keeps its permit until it
 * ends, and a late success is an idle connection like any other. A connect that finds no permit is deferred, not
 * attempted, and started in arrival order as permits come back; one that waited longer than the pool's connection
 * timeout is failed instead, as its checkout has timed out by then.
 *
 * <p>When connects wait and the router has reported which connections are borrowed ({@link Settings#evictIdle}), an
 * idle connection is closed to free a permit: only one of a member with no checkout in progress, so that its pool can't
 * be handing that same connection to a waiter, and no checkout starts on a member while one of its connections is
 * being evicted: the router admits each with {@link #tryStartCheckout}, which checks and registers under one lock.
 *
 * <p>Thread-safe. Bookkeeping happens under this object's lock; every callback (starting a connect, closing a socket,
 * the listener) runs after it's released.
 */
public final class PhysicalLedger {
  private final Settings settings;
  private final RoutingClock clock;
  private final EstablishmentListener listener;

  private final ArrayDeque<Deferred> deferred = new ArrayDeque<>();
  private final Map<Long, Entry> entries = new LinkedHashMap<>();
  private final IdentityHashMap<Object, Entry> byPhysical = new IdentityHashMap<>();
  private final Map<Endpoint, Integer> checkouts = new HashMap<>();
  private final Set<Endpoint> evictAll = new HashSet<>();

  private long nextId = 1;
  private int live;
  private int peakLive;
  private long attempts;
  private long releases;
  private long evictions;
  private long deferrals;
  private long deferralsExpired;
  private long clientsCreated;
  private long clientsClosed;
  private long clientCloseFailures;

  public PhysicalLedger(Settings settings, RoutingClock clock, EstablishmentListener listener) {
    this.settings = Objects.requireNonNull(settings);
    this.clock = Objects.requireNonNull(clock);
    this.listener = Objects.requireNonNull(listener);
  }

  public Settings settings() {
    return settings;
  }

  RoutingClock clock() {
    return clock;
  }

  EstablishmentListener listener() {
    return listener;
  }

  /** The budget and timings of a ledger. */
  public static final class Settings {
    private final int budget;
    private final Duration establishment;
    private final Duration connectTimeout;
    private final Duration connectionTimeout;
    private final boolean evictIdle;

    /**
     * @param budget the most physical connections, open or connecting, over all members: the pool's {@code maxSize}
     * @param establishment the bound on one attempt, from its permit to a connection ready for the pool
     * @param connectTimeout the TCP connect timeout of each attempt: the transport's, if shorter, else this
     * @param connectionTimeout the pool's checkout timeout: a deferred connect older than this is failed
     * @param evictIdle whether the router reports borrows, so that idle connections may be evicted for a waiting
     *     connect; without it nothing is ever evicted
     */
    public Settings(
        int budget, Duration establishment, Duration connectTimeout, Duration connectionTimeout, boolean evictIdle) {
      if (budget < 1) {
        throw new IllegalArgumentException("The budget must be at least 1: " + budget);
      }
      if (establishment.isNegative() || establishment.isZero()) {
        throw new IllegalArgumentException("The establishment bound must be positive: " + establishment);
      }
      if (establishment.compareTo(connectionTimeout) >= 0) {
        throw new IllegalArgumentException(
            "The establishment bound (" + establishment + ") must be shorter than the connection timeout ("
                + connectionTimeout + ")");
      }
      if (connectTimeout.isNegative() || connectTimeout.isZero() || connectTimeout.compareTo(establishment) > 0) {
        throw new IllegalArgumentException(
            "The connect timeout (" + connectTimeout + ") must be positive and at most the establishment bound ("
                + establishment + ")");
      }
      this.budget = budget;
      this.establishment = establishment;
      this.connectTimeout = connectTimeout;
      this.connectionTimeout = connectionTimeout;
      this.evictIdle = evictIdle;
    }

    public int budget() {
      return budget;
    }

    public Duration establishment() {
      return establishment;
    }

    public Duration connectTimeout() {
      return connectTimeout;
    }

    public Duration connectionTimeout() {
      return connectionTimeout;
    }

    public boolean evictIdle() {
      return evictIdle;
    }
  }

  /** Whoever asked for a permit. Called outside the lock. */
  interface Grant {
    /** A permit is reserved for {@code entry}: begin the connect. */
    void start(Entry entry);

    /** It waited longer than the connection timeout, and won't be attempted. */
    void expire();
  }

  /** The establishment step of an open connection: told how it ended. Called outside the lock. */
  interface Step {
    /** It ended in time: true; false if the bound had passed, and the connection is being closed instead. */
    boolean done();

    void failed(Throwable cause);
  }

  /** One physical connection attempt, and then its connection, until its permit is released. */
  public static final class Entry {
    private final long id;
    private final Endpoint endpoint;
    private final AtomicBoolean released = new AtomicBoolean();
    // Guarded by the ledger's lock
    private boolean open;
    @Nullable private Object physical;
    @Nullable private Runnable closer;
    @Nullable private Step step;
    private boolean hookDone;
    private boolean borrowed;
    private boolean evicting;
    private boolean deliberate;
    /**
     * Its client's close failed: it keeps its permit, but it's no connection anymore. Never idle, borrowable or
     * evicting, and not part of any eviction demand.
     */
    private boolean closeFailed;
    /** Its establishment step failed: it's being closed, and can't become idle or borrowed. */
    private boolean stepFailed;
    /** A {@link #markHookDone} call is deciding its step's outcome: the entry's step can't fail meanwhile. */
    private boolean stepDeciding;
    /** When its permit was reserved, on the ledger's clock: its establishment bound starts here. */
    private long reservedNanos;

    private Entry(long id, Endpoint endpoint) {
      this.id = id;
      this.endpoint = endpoint;
    }

    /** When its permit was reserved, on the ledger's monotonic clock. */
    long reservedNanos() {
      return reservedNanos;
    }

    public long id() {
      return id;
    }

    public Endpoint endpoint() {
      return endpoint;
    }
  }

  private static final class Deferred {
    final Endpoint endpoint;
    final Grant grant;
    @Nullable RoutingClock.Timer timer;

    Deferred(Endpoint endpoint, Grant grant) {
      this.endpoint = endpoint;
      this.grant = grant;
    }
  }

  /** Asks for a permit for a connect to {@code endpoint}: {@code grant} starts now, later, or expires. */
  void request(Endpoint endpoint, Grant grant) {
    List<Runnable> actions = new ArrayList<>();
    synchronized (this) {
      if (live < settings.budget) {
        Entry entry = reserve(endpoint);
        actions.add(() -> grant.start(entry));
      } else {
        Deferred waiting = new Deferred(endpoint, grant);
        deferred.add(waiting);
        deferrals++;
        waiting.timer = clock.schedule(settings.connectionTimeout, () -> expire(waiting));
        collectEvictions(actions);
      }
    }
    run(actions);
  }

  private void expire(Deferred waiting) {
    synchronized (this) {
      if (!deferred.remove(waiting)) {
        return;
      }
      deferralsExpired++;
    }
    listener.deferralExpired(waiting.endpoint);
    waiting.grant.expire();
  }

  private Entry reserve(Endpoint endpoint) {
    Entry entry = new Entry(nextId++, endpoint);
    entry.reservedNanos = clock.nanoTime();
    entries.put(entry.id, entry);
    live++;
    peakLive = Math.max(peakLive, live);
    attempts++;
    return entry;
  }

  /**
   * The attempt's connection is open: it's counted open until {@link #release}. False if the entry's client close has
   * failed: that state is terminal, so the connection isn't counted, and the caller must close it.
   */
  boolean opened(Entry entry, Object physical, Runnable closer, Step step, boolean hookDone) {
    List<Runnable> actions = new ArrayList<>();
    synchronized (this) {
      if (entry.closeFailed) {
        return false;
      }
      if (entry.released.get() || entry.open) {
        throw new IllegalStateException("Entry " + entry.id + " isn't connecting");
      }
      entry.open = true;
      entry.physical = physical;
      entry.closer = closer;
      entry.step = step;
      entry.hookDone = hookDone;
      byPhysical.put(physical, entry);
      collectEvictions(actions);
    }
    run(actions);
    return true;
  }

  /** Gives {@code entry}'s permit back; only its first call does anything. Starts waiting connects. */
  void release(Entry entry) {
    if (!entry.released.compareAndSet(false, true)) {
      return;
    }
    List<Runnable> actions = new ArrayList<>();
    synchronized (this) {
      entries.remove(entry.id);
      if (entry.physical != null) {
        byPhysical.remove(entry.physical);
      }
      live--;
      releases++;
      while (live < settings.budget && !deferred.isEmpty()) {
        Deferred next = deferred.poll();
        RoutingClock.Timer timer = next.timer;
        if (timer != null) {
          timer.cancel();
        }
        Entry started = reserve(next.endpoint);
        actions.add(() -> next.grant.start(started));
      }
      collectEvictions(actions);
    }
    run(actions);
  }

  /** The open entry whose physical connection is {@code physical}; null if none is. */
  @Nullable
  public synchronized Entry entryOf(Object physical) {
    return byPhysical.get(physical);
  }

  /**
   * The establishment of {@code physical}'s connection is over: the pool has it. Cancels its establishment deadline.
   * False if it isn't an open connection of this ledger.
   */
  public boolean markHookDone(Object physical) {
    Step callback;
    Entry entry;
    synchronized (this) {
      entry = byPhysical.get(physical);
      if (entry == null) {
        return false;
      }
      if (entry.hookDone) {
        return true;
      }
      if (entry.stepFailed || entry.stepDeciding) {
        // Failed, or another call is deciding: not (yet) established
        return false;
      }
      // Claims the outcome: stepFailed is refused until it's decided
      entry.stepDeciding = true;
      callback = entry.step;
    }
    // Idle, and so evictable, only once the attempt accepts the step as in time
    boolean accepted = callback == null || callback.done();
    List<Runnable> actions = new ArrayList<>();
    synchronized (this) {
      entry.stepDeciding = false;
      if (!accepted) {
        // Past its bound: the attempt is closing it
        entry.stepFailed = true;
        return false;
      }
      if (entry.released.get()) {
        return false;
      }
      entry.hookDone = true;
      collectEvictions(actions);
    }
    run(actions);
    return true;
  }

  /**
   * The establishment step of {@code physical}'s connection failed, e.g. its session preparation: it's closed, as this
   * package's decision, and counted an establishment failure of its endpoint. False if it isn't an open connection of
   * this ledger, or its step had already ended.
   */
  public boolean stepFailed(Object physical, Throwable cause) {
    Step callback;
    Entry entry;
    synchronized (this) {
      entry = byPhysical.get(physical);
      if (entry == null || entry.hookDone || entry.stepFailed || entry.stepDeciding) {
        // Already decided, or markHookDone is deciding: one outcome only
        return false;
      }
      entry.stepFailed = true;
      entry.deliberate = true;
      callback = entry.step;
    }
    if (callback != null) {
      callback.failed(cause);
    }
    closeDeliberately(entry);
    return true;
  }

  /** Closes {@code entry}'s connection, as this package's own decision: its consequences aren't the member's. */
  /**
   * Marks {@code entry} deliberate, unless released, and closes its connection if the ledger still counts it open.
   * False if it didn't close it, e.g. its client's close has failed meanwhile: whoever holds the socket must close it.
   */
  boolean closeDeliberately(Entry entry) {
    Runnable closer;
    synchronized (this) {
      if (entry.released.get()) {
        return false;
      }
      entry.deliberate = true;
      if (!entry.open) {
        return false;
      }
      closer = entry.closer;
    }
    if (closer == null) {
      return false;
    }
    closer.run();
    return true;
  }

  /**
   * Closes {@code physical}'s connection as this package's decision, e.g. a drain or an explicit close by the router:
   * its closing isn't the member's failure. False if it isn't an open connection of this ledger.
   */
  public boolean closeDeliberately(Object physical) {
    Entry entry;
    synchronized (this) {
      entry = byPhysical.get(physical);
    }
    if (entry == null) {
      return false;
    }
    closeDeliberately(entry);
    return true;
  }

  /** Whether {@code entry}'s connection was closed by this package. */
  synchronized boolean isDeliberate(Entry entry) {
    return entry.deliberate;
  }

  /** The router handed {@code physical}'s connection out. False if it isn't an open connection of this ledger. */
  public synchronized boolean borrowed(Object physical) {
    Entry entry = byPhysical.get(physical);
    if (entry == null || entry.closeFailed || entry.stepFailed) {
      return false;
    }
    entry.borrowed = true;
    return true;
  }

  /** The router's borrower gave {@code physical}'s connection back. */
  public void returned(Object physical) {
    List<Runnable> actions = new ArrayList<>();
    synchronized (this) {
      Entry entry = byPhysical.get(physical);
      if (entry == null) {
        return;
      }
      entry.borrowed = false;
      collectEvictions(actions);
    }
    run(actions);
  }

  /**
   * Starts a router checkout on {@code endpoint}'s pool, unless one of its connections is being evicted: checked and
   * registered atomically, so no eviction can begin in between. While it's in progress none of the pool's connections
   * is evicted. False if refused: the checkout must wait, e.g. in the router's queue, and try again.
   */
  public synchronized boolean tryStartCheckout(Endpoint endpoint) {
    if (evictingLocked(endpoint)) {
      return false;
    }
    checkouts.merge(endpoint, 1, Integer::sum);
    return true;
  }

  /** Router checkouts in progress on {@code endpoint}'s pool. */
  synchronized int checkoutsInProgress(Endpoint endpoint) {
    return checkouts.getOrDefault(endpoint, 0);
  }

  /** A checkout on {@code endpoint}'s pool ended, with or without a connection. */
  public void checkoutEnded(Endpoint endpoint) {
    List<Runnable> actions = new ArrayList<>();
    synchronized (this) {
      Integer count = checkouts.get(endpoint);
      if (count == null) {
        throw new IllegalStateException("No checkout in progress on " + endpoint);
      }
      if (count == 1) {
        checkouts.remove(endpoint);
      } else {
        checkouts.put(endpoint, count - 1);
      }
      collectEvictions(actions);
    }
    run(actions);
  }

  /** Whether one of {@code endpoint}'s connections is being evicted: the router must start no checkout on it. */
  public synchronized boolean evicting(Endpoint endpoint) {
    return evictingLocked(endpoint);
  }

  private boolean evictingLocked(Endpoint endpoint) {
    for (Entry entry : entries.values()) {
      if (entry.evicting && entry.endpoint.equals(endpoint)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Evicts every idle connection of {@code endpoint}, now and whenever one becomes idle, until {@link #retainIdle}: for
   * an excluded member. Needs {@link Settings#evictIdle}.
   */
  public void evictIdle(Endpoint endpoint) {
    if (!settings.evictIdle) {
      throw new IllegalStateException("Idle connections are evicted only when the router reports borrows");
    }
    List<Runnable> actions = new ArrayList<>();
    synchronized (this) {
      evictAll.add(endpoint);
      collectEvictions(actions);
    }
    run(actions);
  }

  /** Keeps {@code endpoint}'s idle connections again: e.g. its member recovered. */
  public synchronized void retainIdle(Endpoint endpoint) {
    evictAll.remove(endpoint);
  }

  /** Counts a per-attempt client created. */
  synchronized void clientCreated() {
    clientsCreated++;
  }

  /** Counts a per-attempt client closed. */
  synchronized void clientClosed() {
    clientsClosed++;
  }

  /** A per-attempt client's close failed: its entry's permit stays held. Counted, and told to the listener. */
  void clientCloseFailed(Entry entry, Throwable cause) {
    List<Runnable> actions = new ArrayList<>();
    synchronized (this) {
      clientCloseFailures++;
      if (!entry.released.get()) {
        // Still counted live; out of every other state, and of the eviction demand
        entry.closeFailed = true;
        entry.open = false;
        entry.borrowed = false;
        entry.evicting = false;
        if (entry.physical != null) {
          byPhysical.remove(entry.physical);
        }
        collectEvictions(actions);
      }
    }
    listener.clientCloseFailed(entry.endpoint, entry.id, cause);
    run(actions);
  }

  // Under the lock: which idle connections to close now, and mark them
  private void collectEvictions(List<Runnable> actions) {
    if (!settings.evictIdle) {
      return;
    }
    int evictingNow = 0;
    for (Entry entry : entries.values()) {
      if (entry.evicting) {
        evictingNow++;
      }
    }
    int needed = deferred.size() - evictingNow;
    for (Entry entry : entries.values()) {
      if (!idle(entry)) {
        continue;
      }
      boolean excluded = evictAll.contains(entry.endpoint);
      if (excluded || needed > 0) {
        entry.evicting = true;
        entry.deliberate = true;
        evictions++;
        if (!excluded) {
          needed--;
        }
        Runnable closer = entry.closer;
        if (closer != null) {
          actions.add(closer);
        }
      }
    }
  }

  private boolean idle(Entry entry) {
    return entry.open
        && !entry.closeFailed
        && !entry.stepFailed
        && entry.hookDone
        && !entry.borrowed
        && !entry.evicting
        && !entry.released.get()
        && !checkouts.containsKey(entry.endpoint);
  }

  private static void run(List<Runnable> actions) {
    for (Runnable action : actions) {
      action.run();
    }
  }

  /** A consistent reading of the ledger. */
  public synchronized Snapshot snapshot() {
    int open = 0;
    int idle = 0;
    int borrowed = 0;
    int evicting = 0;
    int closeFailed = 0;
    for (Entry entry : entries.values()) {
      if (entry.open) {
        open++;
      }
      if (entry.closeFailed) {
        closeFailed++;
      }
      if (idle(entry)) {
        idle++;
      }
      if (entry.borrowed) {
        borrowed++;
      }
      if (entry.evicting) {
        evicting++;
      }
    }
    return new Snapshot(
        settings.budget,
        live,
        live - open - closeFailed,
        open,
        closeFailed,
        idle,
        borrowed,
        evicting,
        deferred.size(),
        peakLive,
        attempts,
        releases,
        evictions,
        deferrals,
        deferralsExpired,
        clientsCreated,
        clientsClosed,
        clientCloseFailures);
  }

  /**
   * The ledger at one instant. {@code reserved} attempts are connecting; {@code open} connections are connected and not
   * yet closed; {@code closeFailed} entries keep their permits after their client's close failed; {@code live} is all
   * three, never above {@code budget}. {@code idle} counts open connections that are ready,
   * not borrowed, not being evicted, of members without a checkout in progress.
   */
  public static final class Snapshot {
    public final int budget;
    public final int live;
    public final int reserved;
    public final int open;
    /** Entries whose client's close failed: live, holding their permits, and nothing else. */
    public final int closeFailed;
    public final int idle;
    public final int borrowed;
    public final int evicting;
    public final int deferred;
    public final int peakLive;
    public final long attempts;
    public final long releases;
    public final long evictions;
    public final long deferrals;
    public final long deferralsExpired;
    public final long clientsCreated;
    public final long clientsClosed;
    /** Per-attempt clients whose close failed; each keeps its permit. */
    public final long clientCloseFailures;

    Snapshot(
        int budget,
        int live,
        int reserved,
        int open,
        int closeFailed,
        int idle,
        int borrowed,
        int evicting,
        int deferred,
        int peakLive,
        long attempts,
        long releases,
        long evictions,
        long deferrals,
        long deferralsExpired,
        long clientsCreated,
        long clientsClosed,
        long clientCloseFailures) {
      this.budget = budget;
      this.live = live;
      this.reserved = reserved;
      this.open = open;
      this.closeFailed = closeFailed;
      this.idle = idle;
      this.borrowed = borrowed;
      this.evicting = evicting;
      this.deferred = deferred;
      this.peakLive = peakLive;
      this.attempts = attempts;
      this.releases = releases;
      this.evictions = evictions;
      this.deferrals = deferrals;
      this.deferralsExpired = deferralsExpired;
      this.clientsCreated = clientsCreated;
      this.clientsClosed = clientsClosed;
      this.clientCloseFailures = clientCloseFailures;
    }

    /** Per-attempt clients not yet closed. */
    public long clientsLive() {
      return clientsCreated - clientsClosed;
    }

    @Override
    public String toString() {
      return "live " + live + "/" + budget + " (reserved " + reserved + ", open " + open + ", close failed "
          + closeFailed + "), idle " + idle
          + ", borrowed " + borrowed + ", evicting " + evicting + ", deferred " + deferred + ", peak " + peakLive
          + ", attempts " + attempts + ", releases " + releases + ", evictions " + evictions + ", deferrals "
          + deferrals + " (" + deferralsExpired + " expired), clients " + clientsCreated + " created, "
          + clientsClosed + " closed, " + clientCloseFailures + " close failures";
    }
  }
}
