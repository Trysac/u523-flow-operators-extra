package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.milliseconds

/** Tests of throttleFirst and throttleLatest on virtual time. */
@OptIn(ExperimentalCoroutinesApi::class)
class ThrottleTest {
    @Test
    fun throttleFirstEmitsTheItemsThatStartAWindow() {
        runTest {
            val clock = VirtualTimeSource { currentTime }
            val throttled = timedSource(0, 50, 100, 150).throttleFirst(100.milliseconds, clock)
            assertEquals(listOf(0L, 100L), throttled.toList())
        }
    }

    @Test
    fun throttleFirstStartsANewWindowAfterEachEmission() {
        runTest {
            val clock = VirtualTimeSource { currentTime }
            val throttled = timedSource(0, 50, 100, 150, 200).throttleFirst(100.milliseconds, clock)
            assertEquals(listOf(0L, 100L, 200L), throttled.toList())
        }
    }

    @Test
    fun throttleFirstUsesTheMonotonicClockByDefault() {
        runTest {
            assertEquals(listOf(1), flowOf(1, 2, 3).throttleFirst(1.hours).toList())
        }
    }

    @Test
    fun throttleFirstOfAnEmptyFlowEmitsNothing() {
        runTest {
            assertTrue(flowOf<Int>().throttleFirst(1.hours).toList().isEmpty())
        }
    }

    @Test
    fun throttleFirstPassesTheFailureThrough() {
        runTest {
            val source =
                flow<Int> {
                    emit(1)
                    error("boom")
                }
            val received = mutableListOf<Int>()
            val failure =
                assertThrows<IllegalStateException> {
                    source.throttleFirst(1.hours).collect { received.add(it) }
                }
            assertEquals(listOf(1), received)
            assertEquals("boom", failure.message)
        }
    }

    @Test
    fun throttleFirstStopsTheSourceWhenTheCollectorStops() {
        runTest {
            var closed = false
            val source =
                flow<Int> {
                    try {
                        emit(1)
                        emit(2)
                    } finally {
                        closed = true
                    }
                }
            assertEquals(1, source.throttleFirst(1.hours).first())
            assertTrue(closed)
        }
    }

    @Test
    fun throttleLatestEmitsTheLastItemWhenItsWindowEnds() {
        runTest {
            val seen = mutableListOf<Pair<Long, Long>>()
            timedSource(0, 50, 100, 150).throttleLatest(100.milliseconds).collect {
                seen.add(currentTime to it)
            }
            assertEquals(listOf(0L to 0L, 100L to 100L, 200L to 150L), seen)
        }
    }

    @Test
    fun throttleLatestEmitsTheItemsAtZeroOneHundredAndOneHundredFifty() {
        runTest {
            val values = timedSource(0, 50, 100, 150).throttleLatest(100.milliseconds).toList()
            assertEquals(listOf(0L, 100L, 150L), values)
        }
    }

    @Test
    fun throttleLatestWaitsForTheWindowEndWhenTheSourceEnds() {
        runTest {
            val seen = mutableListOf<Pair<Long, Long>>()
            timedSource(0, 10).throttleLatest(100.milliseconds).collect { seen.add(currentTime to it) }
            assertEquals(listOf(0L to 0L, 100L to 10L), seen)
        }
    }

    @Test
    fun throttleLatestEmitsAtOnceAfterAnIdleWindow() {
        runTest {
            val seen = mutableListOf<Pair<Long, Long>>()
            timedSource(0, 500).throttleLatest(100.milliseconds).collect { seen.add(currentTime to it) }
            assertEquals(listOf(0L to 0L, 500L to 500L), seen)
        }
    }

    @Test
    fun throttleLatestOfAnEmptyFlowEmitsNothing() {
        runTest {
            assertTrue(flowOf<Int>().throttleLatest(100.milliseconds).toList().isEmpty())
        }
    }

    @Test
    fun throttleLatestEmitsTheWaitingItemBeforeTheFailure() {
        runTest {
            val source =
                flow<Int> {
                    emit(1)
                    delay(10)
                    emit(2)
                    error("boom")
                }
            val seen = mutableListOf<Pair<Long, Int>>()
            val failure =
                assertThrows<IllegalStateException> {
                    source.throttleLatest(100.milliseconds).collect { seen.add(currentTime to it) }
                }
            assertEquals(listOf(0L to 1, 10L to 2), seen)
            assertEquals("boom", failure.message)
        }
    }

    @Test
    fun throttleLatestFailureWithNothingWaitingEmitsNothingMore() {
        runTest {
            val source =
                flow<Int> {
                    emit(1)
                    error("boom")
                }
            val received = mutableListOf<Int>()
            assertThrows<IllegalStateException> {
                source.throttleLatest(100.milliseconds).collect { received.add(it) }
            }
            assertEquals(listOf(1), received)
        }
    }

    @Test
    fun throttleLatestStopsTheSourceWhenTheCollectorStops() {
        runTest {
            var cancelled = false
            val source =
                flow<Int> {
                    try {
                        emit(1)
                        awaitCancellation()
                    } finally {
                        cancelled = true
                    }
                }
            assertEquals(1, source.throttleLatest(100.milliseconds).first())
            assertTrue(cancelled)
        }
    }
}
