package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

/** Tests of chunkedBySize. */
class ChunkedBySizeTest {
    @Test
    fun emitsFullChunksThenTheRemainder() {
        runTest {
            val chunks = flowOf(1, 2, 3, 4, 5).chunkedBySize(2).toList()
            assertEquals(listOf(listOf(1, 2), listOf(3, 4), listOf(5)), chunks)
        }
    }

    @Test
    fun anEmptyFlowEmitsNothing() {
        runTest {
            val chunks = flowOf<Int>().chunkedBySize(2).toList()
            assertTrue(chunks.isEmpty())
        }
    }

    @Test
    fun anExactMultipleHasNoEmptyTail() {
        runTest {
            val chunks = flowOf(1, 2, 3, 4).chunkedBySize(2).toList()
            assertEquals(listOf(listOf(1, 2), listOf(3, 4)), chunks)
        }
    }

    @Test
    fun sizeOneWrapsEveryItem() {
        runTest {
            val chunks = flowOf(1, 2, 3).chunkedBySize(1).toList()
            assertEquals(listOf(listOf(1), listOf(2), listOf(3)), chunks)
        }
    }

    @Test
    fun aSizeLargerThanTheSourceGivesOneChunk() {
        runTest {
            val chunks = flowOf(1, 2, 3).chunkedBySize(1_000_000).toList()
            assertEquals(listOf(listOf(1, 2, 3)), chunks)
        }
    }

    @Test
    fun theFlowIsColdAndCanBeCollectedTwice() {
        runTest {
            val chunked = flowOf(1, 2, 3).chunkedBySize(2)
            assertEquals(chunked.toList(), chunked.toList())
        }
    }

    @Test
    fun thePendingChunkIsEmittedBeforeTheFailure() {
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
                    source.chunkedBySize(2).collect { received.add(it) }
                }
            assertEquals(listOf(listOf(1, 2), listOf(3)), received)
            assertEquals("boom", failure.message)
        }
    }

    @Test
    fun aFailureWithNoPendingItemsEmitsNoEmptyChunk() {
        runTest {
            val source =
                flow<Int> {
                    emit(1)
                    emit(2)
                    error("boom")
                }
            val received = mutableListOf<List<Int>>()
            assertThrows<IllegalStateException> {
                source.chunkedBySize(2).collect { received.add(it) }
            }
            assertEquals(listOf(listOf(1, 2)), received)
        }
    }

    @Test
    fun cancellingTheCollectorCancelsTheSource() {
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
            val job = launch(start = CoroutineStart.UNDISPATCHED) { source.chunkedBySize(2).toList() }
            job.cancelAndJoin()
            assertTrue(cancelled)
        }
    }

    @Test
    fun stoppingTheCollectorEarlyStopsTheSource() {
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
            assertEquals(listOf(1), source.chunkedBySize(1).first())
            assertTrue(closed)
        }
    }
}
