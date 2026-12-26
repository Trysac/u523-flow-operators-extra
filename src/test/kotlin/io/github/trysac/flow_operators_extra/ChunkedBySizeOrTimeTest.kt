package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import kotlin.time.Duration.Companion.milliseconds

/** Tests of chunkedBySizeOrTime on virtual time. */
@OptIn(ExperimentalCoroutinesApi::class)
class ChunkedBySizeOrTimeTest {
    @Test
    fun emitsAtTheSizeOrAfterTheWaitWhicheverIsFirst() {
        runTest {
            val source =
                flow<Long> {
                    emitAll(timedSource(0, 50, 300, 310, 320))
                    delay(1_000)
                }
            val seen = mutableListOf<Pair<Long, List<Long>>>()
            source.chunkedBySizeOrTime(maxSize = 3, maxWait = 100.milliseconds).collect {
                seen.add(currentTime to it)
            }
            assertEquals(listOf(100L to listOf(0L, 50L), 320L to listOf(300L, 310L, 320L)), seen)
        }
    }

    @Test
    fun theWaitStartsWithTheFirstItemOfEachBatch() {
        runTest {
            val source =
                flow<Long> {
                    emitAll(timedSource(0, 60, 150, 190))
                    delay(1_000)
                }
            val seen = mutableListOf<Pair<Long, List<Long>>>()
            source.chunkedBySizeOrTime(maxSize = 3, maxWait = 100.milliseconds).collect {
                seen.add(currentTime to it)
            }
            assertEquals(listOf(100L to listOf(0L, 60L), 250L to listOf(150L, 190L)), seen)
        }
    }

    @Test
    fun anIdleSourceEmitsNoEmptyBatch() {
        runTest {
            val source = flow<Int> { delay(1_000) }
            val batches = source.chunkedBySizeOrTime(maxSize = 3, maxWait = 100.milliseconds).toList()
            assertTrue(batches.isEmpty())
            assertEquals(1_000L, currentTime)
        }
    }

    @Test
    fun whenTheSourceEndsThePendingBatchIsEmittedAtOnce() {
        runTest {
            val source = timedSource(0, 40)
            val seen = mutableListOf<Pair<Long, List<Long>>>()
            source.chunkedBySizeOrTime(maxSize = 5, maxWait = 100.milliseconds).collect {
                seen.add(currentTime to it)
            }
            assertEquals(listOf(40L to listOf(0L, 40L)), seen)
        }
    }

    @Test
    fun splitsASourceThatIsFasterThanTheWait() {
        runTest {
            val batches = flowOf(1, 2, 3, 4, 5, 6, 7).chunkedBySizeOrTime(3, 100.milliseconds).toList()
            assertEquals(listOf(listOf(1, 2, 3), listOf(4, 5, 6), listOf(7)), batches)
        }
    }

    @Test
    fun aMaxSizeOfOneEmitsEveryItemAlone() {
        runTest {
            val batches = flowOf(1, 2, 3).chunkedBySizeOrTime(1, 100.milliseconds).toList()
            assertEquals(listOf(listOf(1), listOf(2), listOf(3)), batches)
        }
    }

    @Test
    fun thePendingBatchIsEmittedBeforeTheFailure() {
        runTest {
            val source =
                flow<Int> {
                    emit(1)
                    emit(2)
                    error("boom")
                }
            val received = mutableListOf<List<Int>>()
            val failure =
                assertThrows<IllegalStateException> {
                    source.chunkedBySizeOrTime(3, 100.milliseconds).collect { received.add(it) }
                }
            assertEquals(listOf(listOf(1, 2)), received)
            assertEquals("boom", failure.message)
        }
    }

    @Test
    fun aFailureWithNoPendingItemsEmitsNoBatch() {
        runTest {
            val source = flow<Int> { error("boom") }
            val received = mutableListOf<List<Int>>()
            assertThrows<IllegalStateException> {
                source.chunkedBySizeOrTime(3, 100.milliseconds).collect { received.add(it) }
            }
            assertTrue(received.isEmpty())
        }
    }

    @Test
    fun stoppingTheCollectorAfterTheFirstBatchCancelsTheSource() {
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
            val batch = source.chunkedBySizeOrTime(5, 100.milliseconds).first()
            assertEquals(listOf(1), batch)
            assertEquals(100L, currentTime)
            assertTrue(cancelled)
        }
    }

    @Test
    fun cancellingTheCollectorCancelsTheSourceAndTheTimer() {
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
            val job = launch { source.chunkedBySizeOrTime(5, 100.milliseconds).toList() }
            delay(10)
            job.cancelAndJoin()
            assertTrue(cancelled)
        }
    }
}
