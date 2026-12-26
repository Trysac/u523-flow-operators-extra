package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

/** Tests of windowed. */
class WindowedTest {
    @Test
    fun emitsOnlyFullWindowsByDefault() {
        runTest {
            val windows = flowOf(1, 2, 3, 4).windowed(size = 3, step = 1).toList()
            assertEquals(listOf(listOf(1, 2, 3), listOf(2, 3, 4)), windows)
        }
    }

    @Test
    fun partialWindowsAddTheWindowsAtTheEnd() {
        runTest {
            val windows = flowOf(1, 2, 3, 4).windowed(size = 3, step = 1, partialWindows = true).toList()
            assertEquals(listOf(listOf(1, 2, 3), listOf(2, 3, 4), listOf(3, 4), listOf(4)), windows)
        }
    }

    @Test
    fun aStepLargerThanTheSizeSkipsItems() {
        runTest {
            val source = flowOf(1, 2, 3, 4, 5, 6, 7)
            assertEquals(listOf(listOf(1, 2), listOf(4, 5)), source.windowed(size = 2, step = 3).toList())
            val partial = source.windowed(size = 2, step = 3, partialWindows = true).toList()
            assertEquals(listOf(listOf(1, 2), listOf(4, 5), listOf(7)), partial)
        }
    }

    @Test
    fun aSourceShorterThanTheSizeGivesNoFullWindow() {
        runTest {
            val source = flowOf(1, 2)
            assertTrue(source.windowed(size = 3).toList().isEmpty())
            assertEquals(listOf(listOf(1, 2), listOf(2)), source.windowed(size = 3, partialWindows = true).toList())
        }
    }

    @Test
    fun anEmptyFlowEmitsNothing() {
        runTest {
            assertTrue(flowOf<Int>().windowed(size = 2, partialWindows = true).toList().isEmpty())
        }
    }

    @Test
    fun aStepEqualToTheSizeGivesDisjointWindows() {
        runTest {
            val windows = flowOf(1, 2, 3, 4, 5).windowed(size = 2, step = 2, partialWindows = true).toList()
            assertEquals(listOf(listOf(1, 2), listOf(3, 4), listOf(5)), windows)
        }
    }

    @Test
    fun partialWindowsAreEmittedBeforeTheFailure() {
        runTest {
            val source =
                flow<Int> {
                    emit(1)
                    emit(2)
                    emit(3)
                    error("boom")
                }
            val received = mutableListOf<List<Int>>()
            val failure =
                assertThrows<IllegalStateException> {
                    source.windowed(size = 2, partialWindows = true).collect { received.add(it) }
                }
            assertEquals(listOf(listOf(1, 2), listOf(2, 3), listOf(3)), received)
            assertEquals("boom", failure.message)
        }
    }

    @Test
    fun withoutPartialWindowsOnlyFullWindowsPrecedeTheFailure() {
        runTest {
            val source =
                flow<Int> {
                    emit(1)
                    emit(2)
                    emit(3)
                    error("boom")
                }
            val received = mutableListOf<List<Int>>()
            assertThrows<IllegalStateException> {
                source.windowed(size = 2).collect { received.add(it) }
            }
            assertEquals(listOf(listOf(1, 2), listOf(2, 3)), received)
        }
    }
}
