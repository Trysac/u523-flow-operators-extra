package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.constraints.IntRange
import net.jqwik.api.constraints.Size
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import kotlin.time.Duration.Companion.milliseconds

/** Property tests of the throttling operators against simple reference models. */
@OptIn(ExperimentalCoroutinesApi::class)
class ThrottlePropertiesTest {
    private fun ascendingTimes(raw: List<Int>): List<Long> = raw.map { it.mod(1000).toLong() }.sorted()

    @Property(tries = 200)
    fun throttleFirstMatchesASimpleModel(
        @ForAll @Size(max = 30) raw: List<Int>,
        @ForAll @IntRange(min = 1, max = 300) windowMillis: Int,
    ) {
        runTest {
            val times = ascendingTimes(raw)
            val expected = mutableListOf<Long>()
            var last: Long? = null
            for (time in times) {
                val previous = last
                if (previous == null || time - previous >= windowMillis) {
                    expected.add(time)
                    last = time
                }
            }
            val clock = VirtualTimeSource { currentTime }
            val actual = timedSource(*times.toLongArray()).throttleFirst(windowMillis.milliseconds, clock).toList()
            assertEquals(expected, actual)
        }
    }

    @Property(tries = 200)
    fun throttleLatestKeepsASubsequenceEndingWithTheLastItem(
        @ForAll @Size(max = 30) raw: List<Int>,
        @ForAll @IntRange(min = 1, max = 300) windowMillis: Int,
    ) {
        runTest {
            val times = ascendingTimes(raw)
            val actual = timedSource(*times.toLongArray()).throttleLatest(windowMillis.milliseconds).toList()
            assertEquals(times.isEmpty(), actual.isEmpty())
            if (times.isNotEmpty()) {
                assertEquals(times.last(), actual.last())
            }
            val remaining = times.iterator()
            assertTrue(actual.all { emitted -> remaining.asSequence().any { it == emitted } })
        }
    }
}
