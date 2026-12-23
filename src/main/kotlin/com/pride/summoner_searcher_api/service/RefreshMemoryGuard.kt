package com.pride.summoner_searcher_api.service

import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import java.util.concurrent.atomic.AtomicLong

enum class RefreshMemoryPressure { NORMAL, ELEVATED, CRITICAL }

data class RefreshMemoryAssessment(
    val pressure: RefreshMemoryPressure,
    /** Old-generation pressure ratio used for the decision (or whole-heap ratio when no old-gen pool exists). */
    val heapPressureRatio: Double,
    /** Container (cgroup anonymous memory) ratio, or null when the process has no bounded cgroup limit. */
    val containerRatio: Double?,
    val sampleFailed: Boolean = false
)

/**
 * Memory guard for profile refreshes (stale-hit background refreshes, cold loads, season backfill follow-ups).
 *
 * Why a separate guard: the profile path used a container-only ratio. With a 1280 MiB container and a heap capped
 * at a fraction of it, the container ratio stays low while the heap itself is full, so the old check never tripped
 * before the Dec 23 OOM. The collector keeps its own guard ([CohortBenchmarkService]) unchanged.
 *
 * Heap signal: old-generation occupancy, counted as pressure only when BOTH the current occupancy and the occupancy
 * right after the last old-gen collection are high (the same post-GC principle as
 * `MemoryPoolMXBean.setCollectionUsageThreshold`). A full tenured space that a GC would empty is not pressure; a
 * tenured space that stays full after collection is. Current occupancy is an upper bound of the live set, so
 * "current below threshold" always means no pressure.
 *
 * Container signal: cgroup anonymous memory (excludes reclaimable page cache) against the cgroup limit, so native
 * memory growth (threads, metaspace, direct buffers) is covered as well.
 *
 * CRITICAL rejects user-triggered cold loads. Because the post-GC figure is only refreshed by an old-gen collection,
 * a CRITICAL verdict based on the heap is confirmed once with an explicit GC (rate limited) before it is returned,
 * so a stale post-GC value cannot keep rejecting users after load has gone away.
 */
@Component
class RefreshMemoryGuard(
    private val memoryStatsProvider: MemoryStatsProvider,
    @Value("\${profile.refresh.memory.elevated-heap-ratio:0.75}")
    private val elevatedHeapRatio: Double = 0.75,
    @Value("\${profile.refresh.memory.critical-heap-ratio:0.90}")
    private val criticalHeapRatio: Double = 0.90,
    @Value("\${profile.refresh.memory.elevated-container-ratio:0.85}")
    private val elevatedContainerRatio: Double = 0.85,
    @Value("\${profile.refresh.memory.critical-container-ratio:0.93}")
    private val criticalContainerRatio: Double = 0.93,
    @Value("\${profile.refresh.memory.gc-confirm-min-interval-ms:30000}")
    private val gcConfirmMinIntervalMs: Long = 30_000L,
    private val timeProvider: TimeProvider = SystemTimeProvider(),
    private val gcRequester: () -> Unit = { System.gc() }
) {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val lastGcConfirmAtMs = AtomicLong(Long.MIN_VALUE)

    init {
        require(elevatedHeapRatio in 0.0..1.0 && criticalHeapRatio in elevatedHeapRatio..1.0) {
            "profile.refresh.memory heap ratios must satisfy 0 <= elevated <= critical <= 1"
        }
        require(elevatedContainerRatio in 0.0..1.0 && criticalContainerRatio in elevatedContainerRatio..1.0) {
            "profile.refresh.memory container ratios must satisfy 0 <= elevated <= critical <= 1"
        }
    }

    fun assess(): RefreshMemoryAssessment {
        val first = sampleAndClassify()
        if (first.pressure != RefreshMemoryPressure.CRITICAL || first.sampleFailed) {
            return first
        }
        val heapDriven = first.heapPressureRatio >= criticalHeapRatio
        if (!heapDriven || !tryReserveGcConfirmation()) {
            return first
        }
        gcRequester()
        val confirmed = sampleAndClassify()
        if (confirmed.pressure != RefreshMemoryPressure.CRITICAL) {
            logger.info(
                "Refresh memory guard: CRITICAL heap verdict cleared after GC confirmation (heapRatio {} -> {}).",
                "%.3f".format(first.heapPressureRatio), "%.3f".format(confirmed.heapPressureRatio)
            )
        }
        return confirmed
    }

    private fun tryReserveGcConfirmation(): Boolean {
        val now = timeProvider.now()
        while (true) {
            val last = lastGcConfirmAtMs.get()
            if (last != Long.MIN_VALUE && now - last < gcConfirmMinIntervalMs) return false
            if (lastGcConfirmAtMs.compareAndSet(last, now)) return true
        }
    }

    private fun sampleAndClassify(): RefreshMemoryAssessment {
        val raw = try {
            memoryStatsProvider.sample()
        } catch (e: Exception) {
            // Fail safe for optional work (ELEVATED pauses background refreshes) without rejecting users on a
            // broken sampler (never CRITICAL from a failed sample).
            logger.warn("Refresh memory guard: memory sample failed ({}); treating as ELEVATED.", e.toString())
            return RefreshMemoryAssessment(RefreshMemoryPressure.ELEVATED, Double.NaN, null, sampleFailed = true)
        }
        val heapRatio = heapPressureRatio(raw)
        val containerRatio = containerRatio(raw)
        val pressure = when {
            heapRatio >= criticalHeapRatio || (containerRatio != null && containerRatio >= criticalContainerRatio) ->
                RefreshMemoryPressure.CRITICAL
            heapRatio >= elevatedHeapRatio || (containerRatio != null && containerRatio >= elevatedContainerRatio) ->
                RefreshMemoryPressure.ELEVATED
            else -> RefreshMemoryPressure.NORMAL
        }
        return RefreshMemoryAssessment(pressure, heapRatio, containerRatio)
    }

    internal fun heapPressureRatio(raw: RawMemorySample): Double {
        val oldMax = raw.oldGenMaxBytes?.takeIf { it > 0L }
        val oldUsed = raw.oldGenUsedBytes?.takeIf { it >= 0L }
        if (oldMax != null && oldUsed != null) {
            val currentRatio = oldUsed.toDouble() / oldMax.toDouble()
            val afterGcRatio = raw.oldGenUsedAfterLastGcBytes?.takeIf { it >= 0L }?.let { it.toDouble() / oldMax.toDouble() }
                ?: currentRatio
            return minOf(currentRatio, afterGcRatio)
        }
        if (raw.jvmHeapMaxBytes <= 0L) return 1.0
        return raw.jvmHeapUsedBytes.coerceAtLeast(0L).toDouble() / raw.jvmHeapMaxBytes.toDouble()
    }

    internal fun containerRatio(raw: RawMemorySample): Double? {
        // The kernel's own limit is authoritative here (no configured mirror that can drift from mem_limit).
        val limit = raw.cgroupMemoryMaxBytes?.takeIf { it in 1L..MAX_BOUNDED_CGROUP_LIMIT_BYTES } ?: return null
        val used = raw.cgroupAnonBytes ?: raw.cgroupMemoryCurrentBytes ?: return null
        return used.coerceAtLeast(0L).toDouble() / limit.toDouble()
    }

    companion object {
        /** cgroup limits above this are treated as "unbounded" (host-sized), matching the collector's convention. */
        const val MAX_BOUNDED_CGROUP_LIMIT_BYTES = 68_719_476_736L
    }
}
