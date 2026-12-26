# Architecture

`io.github.trysac:flow-operators-extra` is a small Kotlin library of `Flow` operators that the coroutines library does not provide. Package: `io.github.trysac.flow_operators_extra`. The library uses only the Kotlin standard library and `kotlinx-coroutines-core`.

## Public API

| Operator | Behaviour |
|---|---|
| `chunkedBySize(size)` | Lists of `size` items; the last list may be shorter; never an empty list. |
| `windowed(size, step = 1, partialWindows = false)` | Sliding windows with the results of `List.windowed`. |
| `chunkedBySizeOrTime(maxSize, maxWait)` | A batch at `maxSize` items or `maxWait` after its first item, whichever is first. |
| `throttleFirst(duration, timeSource)` | Emits an item, then drops items for `duration`. |
| `throttleLatest(duration)` | Emits an item, keeps the latest item of each window and emits it when the window ends. |

Invalid arguments throw `IllegalArgumentException` with the messages `size must be positive`, `step must be positive` or `duration must be positive`, when the operator is applied.

## Design

- **Failure.** The source is collected through `catch`, which records an upstream failure and ends the collection normally. The operator then emits its pending data and rethrows the original exception instance. Failures of the downstream collector and cancellation are not recorded, so exception transparency holds.
- **Cancellation.** The sequential operators emit from the collector's own coroutine. The time-based operators run inside `coroutineScope`, so cancelling the collector cancels the source and every timer.
- **Time.** `chunkedBySizeOrTime` and `throttleLatest` use one consumer loop fed by a rendezvous channel of `Item`, `Tick` and `End` events. The source runs in a child coroutine and each timer is a `delay`-based child coroutine. One coroutine owns all state, so no locks are needed.
- **Ties.** A timer yields once before it sends its tick, so an item that arrives at the instant of a window end is handled first. Ties are deterministic on a single-threaded dispatcher.
- **`throttleFirst`** compares timestamps instead of using a timer, through an injectable `TimeSource`.
- **Memory.** `chunkedBySize` and `chunkedBySizeOrTime` hold at most one batch; `windowed` holds at most `size` items; `throttleLatest` holds one item.

## Files

| File | Content |
|---|---|
| `ChunkedBySize.kt`, `Windowed.kt`, `ChunkedBySizeOrTime.kt`, `Throttle.kt` | The public operators. |
| `TimedEvent.kt` | Event type, source and timer helpers of the time-based operators. |
| `FailureBox.kt` | Recording of the upstream failure. |
| `Preconditions.kt`, `Messages.kt` | Argument checks and their message constants. |
