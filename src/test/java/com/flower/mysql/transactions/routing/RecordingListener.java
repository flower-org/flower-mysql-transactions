package com.flower.mysql.transactions.routing;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/** Records each establishment event as {@code kind endpoint #attempt [detail]}. */
final class RecordingListener implements EstablishmentListener {
  final List<String> events = new CopyOnWriteArrayList<>();
  /** Runs when an attempt starts, before its client exists: for races. */
  volatile Runnable onStarted = () -> {};

  @Override
  public void started(Endpoint endpoint, long attempt) {
    events.add("started " + endpoint + " #" + attempt);
    onStarted.run();
  }

  @Override
  public void succeeded(Endpoint endpoint, long attempt) {
    events.add("succeeded " + endpoint + " #" + attempt);
  }

  @Override
  public void failed(Endpoint endpoint, long attempt, Failure failure, @Nullable Throwable cause) {
    events.add("failed " + endpoint + " #" + attempt + " " + failure);
  }

  @Override
  public void closed(Endpoint endpoint, long attempt, boolean deliberate) {
    events.add("closed " + endpoint + " #" + attempt + (deliberate ? " deliberate" : " unexpected"));
  }

  @Override
  public void clientCloseFailed(Endpoint endpoint, long attempt, Throwable cause) {
    events.add("client-close-failed " + endpoint + " #" + attempt);
  }

  @Override
  public void deferralExpired(Endpoint endpoint) {
    events.add("deferral-expired " + endpoint);
  }

  /** The events starting with {@code kind}. */
  List<String> of(String kind) {
    return events.stream().filter(e -> e.startsWith(kind + " ")).collect(Collectors.toList());
  }
}
