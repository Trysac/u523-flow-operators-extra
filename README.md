# flow-operators-extra

Kotlin `Flow` operators the standard library lacks: windows, batches by size or time and throttling, tested on virtual time.

Batching events by size or time and throttling a noisy source are often hand-written in coroutine code, and such code tends to drop the last batch or mishandle cancellation. This library provides five small operators with defined edge behaviour: when the source fails, the pending data is emitted before the original exception reaches the collector, and cancelling the collector cancels the source and any pending timer.

Package: `io.github.trysac.flow_operators_extra`. Licence: MIT.

## Install

The package is not published. Clone the repository, use it as an included build and add the dependency with the coordinate declared in the library's build file:

```kotlin
// settings.gradle.kts of your project
includeBuild("../u523-flow-operators-extra")
```

The library needs `kotlinx-coroutines-core` 1.9 or newer (below 2.0). It has no other runtime dependency.

## Usage

```kotlin
import io.github.trysac.flow_operators_extra.chunkedBySize
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking

fun main() = runBlocking {
    println(flowOf(1, 2, 3, 4, 5).chunkedBySize(2).toList()) // [[1, 2], [3, 4], [5]]
}
```

## Public API

| Function | Behaviour |
|---|---|
| `Flow<T>.chunkedBySize(size: Int): Flow<List<T>>` | Lists of `size` items; the last list may be shorter; an empty flow emits nothing; no empty list is emitted. |
| `Flow<T>.windowed(size: Int, step: Int = 1, partialWindows: Boolean = false): Flow<List<T>>` | Sliding windows with the same results as `List.windowed`. With `partialWindows = true`, the windows at the end that hold fewer than `size` items are emitted too. A step larger than the size skips items. |
| `Flow<T>.chunkedBySizeOrTime(maxSize: Int, maxWait: Duration): Flow<List<T>>` | Emits a batch at `maxSize` items or `maxWait` after its first item, whichever comes first. The wait starts with the first item of each batch, so an idle source emits no empty batch. When the source ends, the pending batch is emitted at once. |
| `Flow<T>.throttleFirst(duration: Duration, timeSource: TimeSource = TimeSource.Monotonic): Flow<T>` | Emits an item, then drops the items that arrive during the next `duration`. An item that arrives exactly `duration` after the last emitted one is emitted. |
| `Flow<T>.throttleLatest(duration: Duration): Flow<T>` | Emits an item at once and opens a window of `duration`. Within the window only the latest item is kept and it is emitted when the window ends. |

### Errors

An invalid argument throws `IllegalArgumentException` when the operator is applied, not when the flow is collected:

- `size must be positive` for a zero or negative `size` or `maxSize`.
- `step must be positive` for a zero or negative `step`.
- `duration must be positive` for a zero or negative `duration` or `maxWait`.

When the source fails, the pending data is emitted first and then the original exception reaches the collector. Cancelling the collector cancels the source.

### Options and limits

- `windowed` holds at most `size` items. `chunkedBySize` and `chunkedBySizeOrTime` hold at most one batch. `throttleLatest` holds one item.
- `throttleFirst` reads time from `timeSource` when an item arrives; it uses no timer. Pass a different `TimeSource` to control time in tests.
- The time-based operators use coroutine `delay`. Their timing is exact only on the coroutine context's clock; a tie between an item and a window end is resolved in favour of the item on a single-threaded dispatcher such as the test dispatcher.
- `throttleLatest` waits for its window end before emitting a pending item when the source completes normally; when the source fails, the pending item is emitted at once.
- The library does not retry, share or buffer flows, and it does not provide Android helpers.

## Why not the stdlib

The standard library provides `List.chunked` and `List.windowed` for lists, but no flow operators with a time dimension. The flow operators here are written so that failure and cancellation keep the same guarantees as the source flow.

## Security

See [docs/SECURITY.md](docs/SECURITY.md) for the threat model and the limits of the library.

## How to verify

```
java scripts/Gradle.java test
java scripts/Check.java
```

The first command runs the unit and property tests; all time tests use `runTest` virtual time. The second runs the gates defined by the repository.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the design and [docs/TESTING.md](docs/TESTING.md) for the test inventory.
