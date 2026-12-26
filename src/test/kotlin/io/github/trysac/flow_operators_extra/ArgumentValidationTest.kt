package io.github.trysac.flow_operators_extra

import kotlinx.coroutines.flow.flowOf
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

/** Tests of the size and step checks of the operators. */
class SizeValidationTest {
    @Test
    fun chunkedBySizeRejectsZero() {
        val error = assertThrows<IllegalArgumentException> { flowOf(1).chunkedBySize(0) }
        assertEquals("size must be positive", error.message)
    }

    @Test
    fun chunkedBySizeRejectsNegative() {
        val error = assertThrows<IllegalArgumentException> { flowOf(1).chunkedBySize(-3) }
        assertEquals("size must be positive", error.message)
    }

    @Test
    fun windowedRejectsZeroSize() {
        val error = assertThrows<IllegalArgumentException> { flowOf(1).windowed(size = 0) }
        assertEquals("size must be positive", error.message)
    }

    @Test
    fun windowedRejectsZeroStep() {
        val error = assertThrows<IllegalArgumentException> { flowOf(1).windowed(size = 1, step = 0) }
        assertEquals("step must be positive", error.message)
    }

    @Test
    fun chunkedBySizeOrTimeRejectsZeroMaxSize() {
        val error =
            assertThrows<IllegalArgumentException> {
                flowOf(1).chunkedBySizeOrTime(maxSize = 0, maxWait = 1.milliseconds)
            }
        assertEquals("size must be positive", error.message)
    }
}

/** Tests of the duration checks of the operators. */
class DurationValidationTest {
    @Test
    fun chunkedBySizeOrTimeRejectsZeroWait() {
        val error =
            assertThrows<IllegalArgumentException> {
                flowOf(1).chunkedBySizeOrTime(maxSize = 3, maxWait = Duration.ZERO)
            }
        assertEquals("duration must be positive", error.message)
    }

    @Test
    fun throttleFirstRejectsZero() {
        val error = assertThrows<IllegalArgumentException> { flowOf(1).throttleFirst(Duration.ZERO) }
        assertEquals("duration must be positive", error.message)
    }

    @Test
    fun throttleLatestRejectsNegative() {
        val error = assertThrows<IllegalArgumentException> { flowOf(1).throttleLatest((-5).milliseconds) }
        assertEquals("duration must be positive", error.message)
    }
}
