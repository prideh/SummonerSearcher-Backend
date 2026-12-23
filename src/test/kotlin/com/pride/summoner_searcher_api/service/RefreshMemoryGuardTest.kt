package com.pride.summoner_searcher_api.service

import io.mockk.every
import io.mockk.mockk
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class RefreshMemoryGuardTest {

    private class MutableClock(var nowMs: Long = 1_000_000L) : TimeProvider {
        override fun now(): Long = nowMs
    }

    private fun sample(
        oldUsed: Long? = null,
        oldMax: Long? = null,
        oldAfterGc: Long? = null,
        heapUsed: Long = 100L,
        heapMax: Long = 1_000L,
        cgroupMax: Long? = null,
        cgroupAnon: Long? = null,
        cgroupCurrent: Long? = null
    ) = RawMemorySample(
        jvmHeapUsedBytes = heapUsed,
        jvmHeapCommittedBytes = heapMax,
        jvmHeapMaxBytes = heapMax,
        cgroupMemoryMaxBytes = cgroupMax,
        cgroupAnonBytes = cgroupAnon,
        cgroupMemoryCurrentBytes = cgroupCurrent,
        oldGenUsedBytes = oldUsed,
        oldGenMaxBytes = oldMax,
        oldGenUsedAfterLastGcBytes = oldAfterGc
    )

    private fun guardFor(
        vararg samples: RawMemorySample,
        clock: TimeProvider = MutableClock(),
        onGc: () -> Unit = {}
    ): RefreshMemoryGuard {
        val queue = ArrayDeque(samples.toList())
        val provider = object : MemoryStatsProvider {
            override fun sample(): RawMemorySample = if (queue.size > 1) queue.removeFirst() else queue.first()
        }
        return RefreshMemoryGuard(memoryStatsProvider = provider, timeProvider = clock, gcRequester = onGc)
    }

    @Test
    fun `low old-gen occupancy is NORMAL`() {
        val guard = guardFor(sample(oldUsed = 300, oldMax = 1_000, oldAfterGc = 200))
        assertEquals(RefreshMemoryPressure.NORMAL, guard.assess().pressure)
    }

    @Test
    fun `full tenured space that the last GC emptied is not pressure`() {
        // Current occupancy is high only because garbage has not been collected yet.
        val guard = guardFor(sample(oldUsed = 980, oldMax = 1_000, oldAfterGc = 150))
        val assessment = guard.assess()
        assertEquals(RefreshMemoryPressure.NORMAL, assessment.pressure)
        assertEquals(0.15, assessment.heapPressureRatio, 1e-9)
    }

    @Test
    fun `old gen that stays high after GC is ELEVATED`() {
        val guard = guardFor(sample(oldUsed = 820, oldMax = 1_000, oldAfterGc = 800))
        assertEquals(RefreshMemoryPressure.ELEVATED, guard.assess().pressure)
    }

    @Test
    fun `CRITICAL heap verdict is confirmed with one GC and cleared when the GC frees memory`() {
        var gcCalls = 0
        val guard = guardFor(
            sample(oldUsed = 990, oldMax = 1_000, oldAfterGc = 950),
            sample(oldUsed = 300, oldMax = 1_000, oldAfterGc = 300),
            onGc = { gcCalls++ }
        )
        assertEquals(RefreshMemoryPressure.NORMAL, guard.assess().pressure)
        assertEquals(1, gcCalls)
    }

    @Test
    fun `CRITICAL heap verdict that survives GC stays CRITICAL and GC confirmation is rate limited`() {
        var gcCalls = 0
        val clock = MutableClock()
        val guard = guardFor(sample(oldUsed = 990, oldMax = 1_000, oldAfterGc = 960), clock = clock, onGc = { gcCalls++ })

        assertEquals(RefreshMemoryPressure.CRITICAL, guard.assess().pressure)
        assertEquals(RefreshMemoryPressure.CRITICAL, guard.assess().pressure)
        assertEquals(1, gcCalls, "second assessment within the interval must not request another GC")

        clock.nowMs += 30_000L
        assertEquals(RefreshMemoryPressure.CRITICAL, guard.assess().pressure)
        assertEquals(2, gcCalls)
    }

    @Test
    fun `container anonymous memory drives pressure against the cgroup limit, ignoring page cache`() {
        val limit = 1_000_000L
        val elevated = guardFor(sample(oldUsed = 10, oldMax = 1_000, oldAfterGc = 10, cgroupMax = limit, cgroupAnon = 870_000L, cgroupCurrent = 990_000L))
        assertEquals(RefreshMemoryPressure.ELEVATED, elevated.assess().pressure)

        var gcCalls = 0
        val critical = guardFor(
            sample(oldUsed = 10, oldMax = 1_000, oldAfterGc = 10, cgroupMax = limit, cgroupAnon = 950_000L),
            onGc = { gcCalls++ }
        )
        assertEquals(RefreshMemoryPressure.CRITICAL, critical.assess().pressure)
        assertEquals(0, gcCalls, "a container-driven CRITICAL verdict is not something a heap GC can clear")

        val pageCacheOnly = guardFor(sample(oldUsed = 10, oldMax = 1_000, oldAfterGc = 10, cgroupMax = limit, cgroupAnon = 200_000L, cgroupCurrent = 990_000L))
        assertEquals(RefreshMemoryPressure.NORMAL, pageCacheOnly.assess().pressure)
    }

    @Test
    fun `unbounded cgroup yields no container signal`() {
        val guard = guardFor(sample(oldUsed = 10, oldMax = 1_000, oldAfterGc = 10, cgroupMax = null, cgroupAnon = 999_999_999L))
        val assessment = guard.assess()
        assertEquals(RefreshMemoryPressure.NORMAL, assessment.pressure)
        assertNull(assessment.containerRatio)
    }

    @Test
    fun `falls back to whole-heap ratio when no old-gen pool is reported`() {
        val guard = guardFor(sample(heapUsed = 800, heapMax = 1_000))
        assertEquals(RefreshMemoryPressure.ELEVATED, guard.assess().pressure)
    }

    @Test
    fun `failed sample sheds optional work but never rejects users`() {
        val provider = mockk<MemoryStatsProvider>()
        every { provider.sample() } throws IllegalStateException("boom")
        val assessment = RefreshMemoryGuard(memoryStatsProvider = provider).assess()
        assertEquals(RefreshMemoryPressure.ELEVATED, assessment.pressure)
        assertTrue(assessment.sampleFailed)
    }
}
