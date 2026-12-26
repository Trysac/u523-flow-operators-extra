# Security notes

## Threat model

`io.github.trysac:flow-operators-extra` is a pure library without I/O. It reads no files, opens no network connection and starts no process. Its inputs are flows and numeric or duration arguments supplied by the caller.

Defended:

- **Invalid arguments.** A zero or negative `size`, `maxSize`, `step` or duration is rejected with an explicit `IllegalArgumentException` when the operator is applied, so an invalid window or batch configuration never reaches the collection.
- **Lost data on failure.** When the source fails, the pending batch, window or throttled item is emitted before the original exception is rethrown. The exception instance is not wrapped.
- **Resource leaks on cancellation.** Cancelling the collector cancels the source and any pending timer; the time-based operators run inside `coroutineScope`.
- **Supply chain.** The runtime dependency is `kotlinx-coroutines-core` only; the test dependency is `kotlinx-coroutines-test`. Dependencies are declared in the library build file.

Not defended:

- **Unbounded memory from large arguments.** A very large `size` or `maxSize` lets `chunkedBySize` or `chunkedBySizeOrTime` hold up to that many items in one batch. The library does not cap these values.
- **Sources that never end.** `chunkedBySizeOrTime` and `throttleLatest` keep their timers running while the source is silent; they do not stop a source that never completes.
- **Hostile or high-rate sources.** The library does not rate-limit, authenticate or validate the items it carries. Item contents are opaque to it.
- **Timing side channels.** `throttleFirst` and the time-based operators reveal the timing of items to a collector that can observe emissions; they are not designed to hide timing.
- **Thread safety across dispatchers.** Tie ordering is deterministic only on a single-threaded dispatcher. The library does not protect shared state accessed from outside the flow.

## Publishing

The package is not published to any registry. Releases, if any, are git tags in the repository. No signing key or registry credential is stored in the repository.

To report a vulnerability, contact the maintainer through the repository's issue or security channel.
