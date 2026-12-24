package com.flower.mysql.transactions;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;

/** Records each transaction event, for tests. */
final class RecordingObserver implements TransactionObserver {
  private final List<TransactionEvent> events = new ArrayList<>();

  @Override
  public synchronized void onTransaction(TransactionEvent event) {
    events.add(event);
  }

  synchronized List<TransactionEvent> events() {
    return List.copyOf(events);
  }

  /** The one event recorded: one attempt, one event. */
  TransactionEvent single() {
    List<TransactionEvent> recorded = events();
    assertEquals(1, recorded.size(), "events: " + recorded);
    return recorded.get(0);
  }
}
