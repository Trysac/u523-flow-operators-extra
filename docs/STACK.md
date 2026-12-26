# Stack

## Used

| Tool | Why |
|---|---|
| Kotlin 2 on JVM 21 | Language and compiler of the library; the target is Java 21 or newer. |
| kotlinx-coroutines-core 1.9 or newer (below 2.0) | Runtime dependency: `Flow`, channels, `delay` and `coroutineScope`. |
| kotlinx-coroutines-test 1.9 or newer (below 2.0) | Test dependency: `runTest` and virtual time. |
| Kotlin standard library | `ArrayDeque`, `TimeSource` and `Duration`; no other runtime library. |
| JUnit 5 | Example-based tests on the JUnit Platform. |
| jqwik | Property-based tests with generated lists and parameters. |
| Gradle (Kotlin DSL) | Build and test runner; the build is driven by `scripts/Gradle.java`. |

## Discarded

No discarded tools are recorded for this project.
