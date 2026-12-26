# Testing

## Running

```sh
java scripts/Gradle.java test   # JUnit 5 and jqwik tests
java scripts/Check.java         # the repository gates
```

## Test inventory

All tests are in `src/test/kotlin/io/github/trysac/flow_operators_extra/`.

| File | Classes | What it covers |
|---|---|---|
| `ArgumentValidationTest.kt` | `SizeValidationTest`, `DurationValidationTest` | Zero and negative `size`, `maxSize` and `step` give `size must be positive` or `step must be positive`; zero and negative durations give `duration must be positive`. |
| `ChunkedBySizeTest.kt` | `ChunkedBySizeTest` | Full chunks and the remainder, empty flow, exact multiples, size one, size larger than the source, cold flow, failure with the pending chunk, cancellation and early stop. |
| `WindowedTest.kt` | `WindowedTest` | Full windows, partial windows, step larger than size, short source, empty flow, step equal to size, failure with partial windows. |
| `ChunkedBySizeOrTimeTest.kt` | `ChunkedBySizeOrTimeTest` | Emission at size or wait, wait starting with the first item, idle source, end of source, splitting of a fast source, `maxSize` of one, failure with the pending batch, cancellation. Uses `runTest` virtual time. |
| `ThrottleTest.kt` | `ThrottleTest` | `throttleFirst` window starts, default monotonic clock, empty flow, failure, early stop; `throttleLatest` window ends, the 0, 100, 150 ms example, end of source, idle window, empty flow, failure with a waiting item, early stop. |
| `BatchingPropertiesTest.kt` | `ChunkingPropertiesTest`, `WindowedPropertiesTest` | `chunkedBySize` matches `List.chunked`; timed batches join back to the source and respect `maxSize`; `windowed` matches `List.windowed`. |
| `ThrottlePropertiesTest.kt` | `ThrottlePropertiesTest` | `throttleFirst` matches a simple reference model; `throttleLatest` keeps a subsequence that ends with the last item. |
| `LiteralOutputTest.kt` | `LiteralOutputTest` | The rendered output of the documented `chunkedBySize` and `windowed` examples. |
| `VirtualTimeSource.kt` | none | Test helper: a `TimeSource` over the virtual clock and the `timedSource` flow. It contains no tests. |

## Policy

- Tests exercise the public API and assert returned values and thrown exceptions with their messages.
- Property tests state invariants such as joining back to the source and agreement with the standard library.
- Time tests use `runTest` virtual time and perform no real delay.
- Tests use no network and no wall clock.
- Line coverage target: at least 80 %.

## Tiers

No test in the repository is tagged as a conformance test and no CI-only test tier exists in the test sources. All tests run locally with the test command above.
