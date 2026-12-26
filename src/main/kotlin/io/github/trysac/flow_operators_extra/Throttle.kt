package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.FlowCollector
import kotlinx.coroutines.flow.flow
import kotlin.time.Duration
import kotlin.time.TimeMark
import kotlin.time.TimeSource

private const val NO_GENERATION = 0L

/** Holds the latest pending value, which may itself be null. */
private class Slot<T>(
    /** The held value. */
    val value: T,
)

/** The consumer loop of [throttleLatest]: one coroutine owns the window and the pending value. */
private class LatestThrottler<T>(
    private val window: Duration,
    private val scope: CoroutineScope,
    private val events: Channel<TimedEvent<T>>,
    private val downstream: FlowCollector<T>,
    private val failure: FailureBox,
) {
    private var windowOpen = false
    private var pending: Slot<T>? = null
    private var timer: Job? = null
    private var sourceDone = false

    /** Handles events until the source has ended and no value is waiting for a window end. */
    suspend fun run() {
        while (!isFinished()) {
            when (val event = events.receive()) {
                is TimedEvent.Item -> onItem(event.value)
                is TimedEvent.Tick -> onTick()
                TimedEvent.End -> onEnd()
            }
        }
        timer?.cancel()
    }

    private fun isFinished(): Boolean = sourceDone && pending == null

    private suspend fun onItem(value: T) {
        if (windowOpen) {
            pending = Slot(value)
        } else {
            emitAndOpenWindow(value)
        }
    }

    private suspend fun onTick() {
        windowOpen = false
        val slot = pending
        pending = null
        if (slot != null) {
            emitAndOpenWindow(slot.value)
        }
    }

    private suspend fun onEnd() {
        sourceDone = true
        val slot = pending
        if (slot != null && failure.hasFailed()) {
            pending = null
            downstream.emit(slot.value)
        }
    }

    private suspend fun emitAndOpenWindow(value: T) {
        windowOpen = true
        timer = scope.launchTimer(events, window, NO_GENERATION)
        downstream.emit(value)
    }
}

/**
 * Emits an item, then drops the items that arrive during the next [duration]. An item that
 * arrives exactly [duration] after the last emitted one is emitted.
 *
 * Elapsed time is read from [timeSource]; pass a virtual time source in tests. Failures of the
 * source and cancellation of the collector pass through unchanged.
 *
 * @throws IllegalArgumentException with the message `duration must be positive` (thrown when
 *   the operator is applied)
 */
public fun <T> Flow<T>.throttleFirst(
    duration: Duration,
    timeSource: TimeSource = TimeSource.Monotonic,
): Flow<T> {
    requirePositiveDuration(duration)
    val source = this
    return flow {
        var windowStart: TimeMark? = null
        source.collect { value ->
            val mark = windowStart
            if (mark == null || mark.elapsedNow() >= duration) {
                windowStart = timeSource.markNow()
                emit(value)
            }
        }
    }
}

/**
 * Emits the first item at once and opens a window of [duration]. Of the items that arrive during
 * the window only the latest is kept; it is emitted when the window ends, and that emission opens
 * the next window. When the source ends with an item still waiting, the item is emitted when its
 * window ends. An item that arrives at the very instant a window ends belongs to that window.
 *
 * When the source fails, the waiting item is emitted at once and then the original exception
 * reaches the collector. Cancelling the collector cancels the source and the pending timer.
 * Delays use the coroutine context, so they run on virtual time in `runTest`.
 *
 * @throws IllegalArgumentException with the message `duration must be positive` (thrown when
 *   the operator is applied)
 */
public fun <T> Flow<T>.throttleLatest(duration: Duration): Flow<T> {
    requirePositiveDuration(duration)
    val source = this
    return flow {
        val downstream = this
        val failure = FailureBox()
        coroutineScope {
            val events = Channel<TimedEvent<T>>()
            launchSource(source, failure, events)
            LatestThrottler(duration, this, events, downstream, failure).run()
            failure.throwIfFailed()
        }
    }
}
