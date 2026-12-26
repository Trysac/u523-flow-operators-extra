# Single-consumer event loop for the time-based Flow operators

Status: accepted (generated, pending human review)

## Context

chunkedBySizeOrTime and throttleLatest must react to items and to timers, keep the last item or batch when the source ends or fails, cancel the source when the collector is cancelled, and run on runTest virtual time. A shared mutable batch guarded by a lock, or racing select clauses, makes ties and cancellation hard to reason about and often needs experimental coroutine APIs.

## Decision

The source is collected in a child coroutine that sends Item and End events into a rendezvous channel. Timers are delay-based child coroutines that send Tick events into the same channel. One consumer coroutine, running inside coroutineScope and emitting from the collector's own coroutine, owns all state. Upstream failures are recorded with the catch operator and rethrown after the pending data is flushed. Timers yield once before sending, so an item at the instant of a window end is handled first, which the throttleLatest acceptance example needs. throttleFirst compares timestamps from an injectable TimeSource instead.

## Consequences

No locks or experimental APIs are needed, and cancellation and failure paths are the same for both operators. Time runs on the coroutine clock, so tests use virtual time. Ties between an item and a timer are deterministic only on a single-threaded dispatcher. The source is decoupled from the collector by a rendezvous channel, so a slow collector suspends the source.
