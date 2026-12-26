package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow

/** Sliding window state: keeps at most [size] items and skips items when [step] > [size]. */
private class WindowBuffer<T>(
    private val size: Int,
    private val step: Int,
) {
    private val items = ArrayDeque<T>()
    private var toSkip = 0

    /** Adds [value] and returns the window it completes, or null. */
    fun add(value: T): List<T>? {
        if (toSkip > 0) {
            toSkip--
            return null
        }
        items.addLast(value)
        return if (items.size == size) completeWindow() else null
    }

    /** Returns the partial windows left when the source has ended. */
    fun drainPartial(): List<List<T>> {
        val windows = ArrayList<List<T>>()
        while (items.isNotEmpty()) {
            windows.add(items.toList())
            repeat(minOf(step, items.size)) { items.removeFirst() }
        }
        return windows
    }

    private fun completeWindow(): List<T> {
        val window = items.toList()
        if (step >= size) {
            items.clear()
            toSkip = step - size
        } else {
            repeat(step) { items.removeFirst() }
        }
        return window
    }
}

/**
 * Emits sliding windows of [size] items, advancing by [step] items each time, with the same
 * results as `List.windowed` of the standard library.
 *
 * With [partialWindows] set, the windows at the end that hold fewer than [size] items are
 * emitted too. When the source fails, those partial windows are emitted first (only when
 * [partialWindows] is set) and then the original exception reaches the collector. Cancelling the
 * collector cancels the source. Memory is bounded by [size] items.
 *
 * @throws IllegalArgumentException with the message `size must be positive` or
 *   `step must be positive` (thrown when the operator is applied)
 */
public fun <T> Flow<T>.windowed(
    size: Int,
    step: Int = 1,
    partialWindows: Boolean = false,
): Flow<List<T>> {
    requirePositiveSize(size)
    requirePositiveStep(step)
    val source = this
    return flow {
        val buffer = WindowBuffer<T>(size, step)
        val failure = FailureBox()
        source.recordingFailure(failure).collect { value -> buffer.add(value)?.let { emit(it) } }
        if (partialWindows) {
            buffer.drainPartial().forEach { emit(it) }
        }
        failure.throwIfFailed()
    }
}
