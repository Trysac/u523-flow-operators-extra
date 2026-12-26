package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

/** Tests the rendered form of the documented examples. */
class LiteralOutputTest {
    @Test
    fun chunkedBySizeRendersAsDocumented() {
        runTest {
            val text = flowOf(1, 2, 3, 4, 5).chunkedBySize(2).toList().map { it.toString() }
            assertEquals(listOf("[1, 2]", "[3, 4]", "[5]"), text)
        }
    }

    @Test
    fun windowedRendersAsDocumented() {
        runTest {
            val full = flowOf(1, 2, 3, 4).windowed(size = 3, step = 1).toList().map { it.toString() }
            assertEquals(listOf("[1, 2, 3]", "[2, 3, 4]"), full)
            val partial =
                flowOf(1, 2, 3, 4).windowed(size = 3, step = 1, partialWindows = true).toList().map { it.toString() }
            assertEquals(listOf("[1, 2, 3]", "[2, 3, 4]", "[3, 4]", "[4]"), partial)
        }
    }
}
