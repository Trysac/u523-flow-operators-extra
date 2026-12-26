package io.github.trysac.flow_operators_extra

import kotlin.time.Duration

/** Fails with [IllegalArgumentException] when [size] is zero or negative. */
internal fun requirePositiveSize(size: Int) {
    require(size > 0) { SIZE_MESSAGE }
}

/** Fails with [IllegalArgumentException] when [step] is zero or negative. */
internal fun requirePositiveStep(step: Int) {
    require(step > 0) { STEP_MESSAGE }
}

/** Fails with [IllegalArgumentException] when [duration] is zero or negative. */
internal fun requirePositiveDuration(duration: Duration) {
    require(duration.isPositive()) { DURATION_MESSAGE }
}
