package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.SendChannel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.yield
import kotlin.time.Duration

/** What the single consumer loop of a time-based operator can receive. */
internal sealed interface TimedEvent<out T> {
    /** A value of the source. */
    class Item<out T>(
        /** The value. */
        val value: T,
    ) : TimedEvent<T>

    /** A timer fired. */
    class Tick(
        /** The generation of the batch or window the timer belongs to. */
        val generation: Long,
    ) : TimedEvent<Nothing>

    /** The source finished, normally or with a recorded failure. */
    data object End : TimedEvent<Nothing>
}

/**
 * Collects [source] in a child coroutine and forwards its values to [events], followed by
 * [TimedEvent.End]. A failure of the source is recorded in [failure]; cancelling the scope
 * cancels the source.
 */
internal fun <T> CoroutineScope.launchSource(
    source: Flow<T>,
    failure: FailureBox,
    events: SendChannel<TimedEvent<T>>,
) {
    launch {
        source.recordingFailure(failure).collect { events.send(TimedEvent.Item(it)) }
        events.send(TimedEvent.End)
    }
}

/**
 * Starts a timer that sends a [TimedEvent.Tick] to [events] after [wait]. The timer yields once
 * before sending, so an item that arrives at the very instant of the tick is handled first.
 */
internal fun <T> CoroutineScope.launchTimer(
    events: SendChannel<TimedEvent<T>>,
    wait: Duration,
    generation: Long,
): Job =
    launch {
        delay(wait)
        yield()
        events.send(TimedEvent.Tick(generation))
    }
