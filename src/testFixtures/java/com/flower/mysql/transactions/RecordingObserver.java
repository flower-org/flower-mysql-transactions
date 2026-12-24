package com.flower.mysql.transactions;

import java.util.ArrayList;
import java.util.List;

/** Records each transaction event, for tests. */
public final class RecordingObserver implements TransactionObserver {
  private final List<TransactionEvent> events = new ArrayList<>();

  @Override
  public synchronized void onTransaction(TransactionEvent event) {
    events.add(event);
  }

  /** Every event recorded so far, in order. */
  public synchronized List<TransactionEvent> events() {
    return List.copyOf(events);
  }

  /** The one event recorded: one attempt, one event. */
  public TransactionEvent single() {
    List<TransactionEvent> recorded = events();
    if (recorded.size() != 1) {
      throw new AssertionError("expected one event, got: " + recorded);
    }
    return recorded.get(0);
  }

  /** Each recorded event's operation, in order. */
  public List<String> operations() {
    return events().stream().map(TransactionEvent::operation).toList();
  }
}
