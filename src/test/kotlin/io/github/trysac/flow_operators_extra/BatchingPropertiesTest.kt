package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.constraints.IntRange
import net.jqwik.api.constraints.Size
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import kotlin.time.Duration.Companion.milliseconds

/** Property tests: batches join back to the source and match the standard library. */
class ChunkingPropertiesTest {
    @Property(tries = 200)
    fun chunksJoinBackToTheSourceAndMatchTheStandardLibrary(
        @ForAll @Size(max = 60) values: List<Int>,
        @ForAll @IntRange(min = 1, max = 12) size: Int,
    ) {
        runTest {
            val chunks = values.asFlow().chunkedBySize(size).toList()
            assertEquals(values, chunks.flatten())
            assertEquals(values.chunked(size), chunks)
        }
    }

    @Property(tries = 100)
    fun timedBatchesJoinBackToTheSource(
        @ForAll @Size(max = 40) values: List<Int>,
        @ForAll @IntRange(min = 1, max = 8) maxSize: Int,
        @ForAll @IntRange(min = 0, max = 250) gap: Int,
    ) {
        runTest {
            val source =
                flow<Int> {
                    for (value in values) {
                        emit(value)
                        delay(gap.toLong())
                    }
                }
            val batches = source.chunkedBySizeOrTime(maxSize, 100.milliseconds).toList()
            assertEquals(values, batches.flatten())
            assertTrue(batches.all { it.isNotEmpty() && it.size <= maxSize })
        }
    }
}

/** Property test: windowed matches List.windowed of the standard library. */
class WindowedPropertiesTest {
    @Property(tries = 200)
    fun matchesTheStandardLibrary(
        @ForAll @Size(max = 40) values: List<Int>,
        @ForAll @IntRange(min = 1, max = 8) size: Int,
        @ForAll @IntRange(min = 1, max = 8) step: Int,
        @ForAll partialWindows: Boolean,
    ) {
        runTest {
            val actual = values.asFlow().windowed(size, step, partialWindows).toList()
            assertEquals(values.windowed(size, step, partialWindows), actual)
        }
    }
}
