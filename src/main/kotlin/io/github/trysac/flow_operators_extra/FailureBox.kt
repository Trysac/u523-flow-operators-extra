package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.catch

/**
 * Remembers the failure of an upstream flow, so an operator can flush its pending data
 * before it rethrows the original failure.
 */
internal class FailureBox {
    private var failure: Throwable? = null

    /** Returns true once a failure was recorded. */
    fun hasFailed(): Boolean = failure != null

    /** Records [error] as the upstream failure. */
    fun record(error: Throwable) {
        failure = error
    }

    /** Rethrows the recorded failure, if there is one. */
    fun throwIfFailed() {
        val recorded = failure
        if (recorded != null) {
            throw recorded
        }
    }
}

/**
 * Returns a flow that ends normally when this flow fails and records the failure in [box].
 * Failures of the downstream collector and cancellation are never recorded.
 */
internal fun <T> Flow<T>.recordingFailure(box: FailureBox): Flow<T> = catch { box.record(it) }
