package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.FlowCollector
import kotlinx.coroutines.flow.flow
import kotlin.time.Duration

/** The consumer loop of [chunkedBySizeOrTime]: one coroutine owns the batch, so there is no race. */
private class TimedBatcher<T>(
    private val maxSize: Int,
    private val maxWait: Duration,
    private val scope: CoroutineScope,
    private val events: Channel<TimedEvent<T>>,
    private val downstream: FlowCollector<List<T>>,
) {
    private var batch = ArrayList<T>()
    private var generation = 0L
    private var timer: Job? = null
    private var finished = false

    /** Handles events until the source has ended and the last batch was emitted. */
    suspend fun run() {
        while (!finished) {
            when (val event = events.receive()) {
                is TimedEvent.Item -> onItem(event.value)
                is TimedEvent.Tick -> onTick(event.generation)
                TimedEvent.End -> onEnd()
            }
        }
    }

    private suspend fun onItem(value: T) {
        batch.add(value)
        if (batch.size >= maxSize) {
            flush()
        } else if (batch.size == 1) {
            timer = scope.launchTimer(events, maxWait, generation)
        }
    }

    private suspend fun onTick(tickGeneration: Long) {
        if (tickGeneration == generation) {
            flush()
        }
    }

    private suspend fun onEnd() {
        flush()
        finished = true
    }

    private suspend fun flush() {
        timer?.cancel()
        timer = null
        generation++
        if (batch.isNotEmpty()) {
            val full = batch
            batch = ArrayList()
            downstream.emit(full)
        }
    }
}

/**
 * Groups the items of this flow into lists that are emitted when they hold [maxSize] items or
 * when [maxWait] has passed since their first item, whichever comes first. The wait starts with
 * the first item of each batch, so an idle source emits no empty batch. When the source ends,
 * the pending batch is emitted at once.
 *
 * When the source fails, the pending batch is emitted first and then the original exception
 * reaches the collector. Cancelling the collector cancels the source and the pending timer.
 * Delays use the coroutine context, so they run on virtual time in `runTest`.
 *
 * @throws IllegalArgumentException with the message `size must be positive` or
 *   `duration must be positive` (thrown when the operator is applied)
 */
public fun <T> Flow<T>.chunkedBySizeOrTime(
    maxSize: Int,
    maxWait: Duration,
): Flow<List<T>> {
    requirePositiveSize(maxSize)
    requirePositiveDuration(maxWait)
    val source = this
    return flow {
        val downstream = this
        val failure = FailureBox()
        coroutineScope {
            val events = Channel<TimedEvent<T>>()
            launchSource(source, failure, events)
            TimedBatcher(maxSize, maxWait, this, events, downstream).run()
            failure.throwIfFailed()
        }
    }
}
