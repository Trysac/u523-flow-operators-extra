package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlin.time.AbstractLongTimeSource
import kotlin.time.DurationUnit

/** A time source that reads the virtual clock of a test, in milliseconds. */
internal class VirtualTimeSource(
    private val nowMillis: () -> Long,
) : AbstractLongTimeSource(DurationUnit.MILLISECONDS) {
    override fun read(): Long = nowMillis()
}

/** Emits each of [times] (ascending, in milliseconds) as a value when the virtual clock reaches it. */
internal fun timedSource(vararg times: Long): Flow<Long> =
    flow {
        var now = 0L
        for (time in times) {
            delay(time - now)
            now = time
            emit(time)
        }
    }
