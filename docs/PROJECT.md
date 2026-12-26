# Project record

## Objective

Provide the Kotlin Flow operators that the standard library lacks: sliding windows, batches by size or time, and throttling. The operators are tested on virtual time and define their behaviour for failure and cancellation.

## Scope

- In scope: the five public operators `chunkedBySize`, `windowed`, `chunkedBySizeOrTime`, `throttleFirst` and `throttleLatest`, as documented in [README.md](../README.md), with their tests.
- Out of scope: Android helpers, hot-flow sharing and retry operators. Dependencies beyond `kotlinx-coroutines-core` and its test artefact need an accepted decision first. Registry publishing is not done; the package is installed from the repository.

## Timeline

| Date | Event                                                 |
| ---- | ----------------------------------------------------- |
| 2026 | Repository created from the factory utility template. |

## Effort metrics

Measured values only; a value that has not been measured stays "pending measurement".

| Metric                  | Value               |
| ----------------------- | ------------------- |
| Tokens (input / output) | 119764 / 105446     |
| Hours (human)           | pending measurement |
| Cost (USD)              | 0.5697              |
