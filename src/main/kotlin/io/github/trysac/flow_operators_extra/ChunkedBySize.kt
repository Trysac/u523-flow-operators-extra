package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow

/**
 * Groups the items of this flow into lists of [size] items; the last list may be shorter.
 * An empty flow emits nothing and no empty list is ever emitted.
 *
 * When the source fails, the pending list is emitted first and then the original exception
 * reaches the collector. Cancelling the collector cancels the source.
 *
 * @throws IllegalArgumentException with the message `size must be positive` when [size] is
 *   zero or negative (thrown when the operator is applied, not when the flow is collected)
 */
public fun <T> Flow<T>.chunkedBySize(size: Int): Flow<List<T>> {
    requirePositiveSize(size)
    val source = this
    return flow {
        val failure = FailureBox()
        var chunk = ArrayList<T>()
        source.recordingFailure(failure).collect { value ->
            chunk.add(value)
            if (chunk.size == size) {
                val full = chunk
                chunk = ArrayList()
                emit(full)
            }
        }
        if (chunk.isNotEmpty()) {
            emit(chunk)
        }
        failure.throwIfFailed()
    }
}
