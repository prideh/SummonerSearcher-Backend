package com.pride.summoner_searcher_api.service

import com.fasterxml.jackson.databind.ObjectMapper
import com.pride.summoner_searcher_api.dto.*
import com.pride.summoner_searcher_api.model.CohortBenchmarkCellEntity
import com.pride.summoner_searcher_api.model.CohortCellSampleStateEntity
import com.pride.summoner_searcher_api.model.CohortCollectorCheckpointEntity
import com.pride.summoner_searcher_api.repository.CohortBenchmarkCellRepository
import com.pride.summoner_searcher_api.repository.CohortCellSampleStateRepository
import com.pride.summoner_searcher_api.repository.CohortCollectorCheckpointRepository
import com.pride.summoner_searcher_api.repository.IndexedPlayerRepository
import com.pride.summoner_searcher_api.repository.PlayerSeasonStatsRepository
import com.pride.summoner_searcher_api.repository.indexParticipantsFromMatchesBounded
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import java.security.MessageDigest
import java.time.Duration
import java.time.Instant
import kotlin.math.ceil
import kotlin.math.floor
import kotlin.math.roundToLong

data class RawMemorySample(
    val jvmHeapUsedBytes: Long,
    val jvmHeapCommittedBytes: Long,
    val jvmHeapMaxBytes: Long,
    val jvmNonHeapUsedBytes: Long = 0L,
    val jvmMetaspaceUsedBytes: Long = 0L,
    val jvmMetaspaceCommittedBytes: Long = 0L,
    val jvmCompressedClassSpaceUsedBytes: Long = 0L,
    val jvmCompressedClassSpaceCommittedBytes: Long = 0L,
    val jvmCodeCacheUsedBytes: Long = 0L,
    val jvmCodeCacheCommittedBytes: Long = 0L,
    val directBufferUsedBytes: Long = 0L,
    val directBufferCapacityBytes: Long = 0L,
    val mappedBufferUsedBytes: Long = 0L,
    val jvmThreadCount: Int = 0,
    val cgroupMemoryCurrentBytes: Long? = null,
    val cgroupMemoryMaxBytes: Long? = null,
    val cgroupMemoryPeakBytes: Long? = null,
    val cgroupAnonBytes: Long? = null,
    val cgroupFileCacheBytes: Long? = null,
    val cgroupInactiveFileBytes: Long? = null,
    val oldGenGcCount: Long = 0L,
    /** Old-generation (e.g. Serial "Tenured Gen") current occupancy; null when no such heap pool exists. */
    val oldGenUsedBytes: Long? = null,
    /** Old-generation maximum size; null when undefined. */
    val oldGenMaxBytes: Long? = null,
    /** Old-generation occupancy right after its last collection (`MemoryPoolMXBean.collectionUsage`). */
    val oldGenUsedAfterLastGcBytes: Long? = null
)

interface MemoryStatsProvider {
    fun sample(): RawMemorySample
}

@org.springframework.stereotype.Component
class SystemMemoryStatsProvider : MemoryStatsProvider {
    private data class CgroupStatBreakdown(
        val anonBytes: Long?,
        val fileBytes: Long?,
        val inactiveFileBytes: Long?
    )

    override fun sample(): RawMemorySample {
        val rt = Runtime.getRuntime()
        val committed = rt.totalMemory().coerceAtLeast(0L)
        val free = rt.freeMemory().coerceAtLeast(0L)
        val used = (committed - free).coerceAtLeast(0L)
        val max = rt.maxMemory().takeIf { it > 0L && it < Long.MAX_VALUE } ?: committed.coerceAtLeast(1L)
        val nonHeap = try {
            java.lang.management.ManagementFactory.getMemoryMXBean().nonHeapMemoryUsage.used.coerceAtLeast(0L)
        } catch (_: Exception) {
            0L
        }

        var metaspaceUsed = 0L
        var metaspaceCommitted = 0L
        var compressedClassUsed = 0L
        var compressedClassCommitted = 0L
        var codeCacheUsed = 0L
        var codeCacheCommitted = 0L
        var oldGenUsed: Long? = null
        var oldGenMax: Long? = null
        var oldGenUsedAfterGc: Long? = null
        try {
            for (pool in java.lang.management.ManagementFactory.getMemoryPoolMXBeans()) {
                val poolName = pool.name ?: continue
                val usage = pool.usage ?: continue
                when {
                    pool.type == java.lang.management.MemoryType.HEAP &&
                        (poolName.contains("Tenured", ignoreCase = true) || poolName.contains("Old Gen", ignoreCase = true)) -> {
                        oldGenUsed = usage.used.coerceAtLeast(0L)
                        oldGenMax = usage.max.takeIf { it > 0L }
                        oldGenUsedAfterGc = pool.collectionUsage?.used?.coerceAtLeast(0L)
                    }
                    poolName.contains("Metaspace", ignoreCase = true) -> {
                        metaspaceUsed = usage.used.coerceAtLeast(0L)
                        metaspaceCommitted = usage.committed.coerceAtLeast(0L)
                    }
                    poolName.contains("Compressed Class", ignoreCase = true) -> {
                        compressedClassUsed = usage.used.coerceAtLeast(0L)
                        compressedClassCommitted = usage.committed.coerceAtLeast(0L)
                    }
                    poolName.contains("CodeCache", ignoreCase = true) || poolName.contains("CodeHeap", ignoreCase = true) -> {
                        codeCacheUsed += usage.used.coerceAtLeast(0L)
                        codeCacheCommitted += usage.committed.coerceAtLeast(0L)
                    }
                }
            }
        } catch (_: Exception) {
        }

        var directUsed = 0L
        var directCap = 0L
        var mappedUsed = 0L
        try {
            for (bp in java.lang.management.ManagementFactory.getPlatformMXBeans(java.lang.management.BufferPoolMXBean::class.java)) {
                val bpName = bp.name ?: continue
                when {
                    bpName.equals("direct", ignoreCase = true) -> {
                        directUsed = bp.memoryUsed.coerceAtLeast(0L)
                        directCap = bp.totalCapacity.coerceAtLeast(0L)
                    }
                    bpName.equals("mapped", ignoreCase = true) -> {
                        mappedUsed += bp.memoryUsed.coerceAtLeast(0L)
                    }
                }
            }
        } catch (_: Exception) {
        }

        val threadCount = try {
            java.lang.management.ManagementFactory.getThreadMXBean().threadCount.coerceAtLeast(0)
        } catch (_: Exception) {
            0
        }

        var oldGenGcCount = 0L
        try {
            for (gc in java.lang.management.ManagementFactory.getGarbageCollectorMXBeans()) {
                val gcName = gc.name ?: ""
                val pools = gc.memoryPoolNames ?: emptyArray()
                val isOldOrFullCollector = gcName.contains("MarkSweep", ignoreCase = true) ||
                    gcName.contains("Old", ignoreCase = true) ||
                    gcName.contains("Major", ignoreCase = true) ||
                    pools.any { it.contains("Tenured", ignoreCase = true) || it.contains("Old", ignoreCase = true) }
                if (isOldOrFullCollector && gc.collectionCount > 0L) {
                    oldGenGcCount += gc.collectionCount
                }
            }
        } catch (_: Exception) {
        }

        val cgroupCurrent = readLongFromFile("/sys/fs/cgroup/memory.current")
            ?: readLongFromFile("/sys/fs/cgroup/memory/memory.usage_in_bytes")
        val cgroupMax = readLongFromFile("/sys/fs/cgroup/memory.max")
            ?: readLongFromFile("/sys/fs/cgroup/memory/memory.limit_in_bytes")?.takeIf { it in 1L..68_719_476_736L }
        val cgroupPeak = readLongFromFile("/sys/fs/cgroup/memory.peak")
            ?: readLongFromFile("/sys/fs/cgroup/memory/memory.max_usage_in_bytes")
        val cgroupStat = readCgroupStatBreakdown()

        return RawMemorySample(
            jvmHeapUsedBytes = used,
            jvmHeapCommittedBytes = committed,
            jvmHeapMaxBytes = max,
            jvmNonHeapUsedBytes = nonHeap,
            jvmMetaspaceUsedBytes = metaspaceUsed,
            jvmMetaspaceCommittedBytes = metaspaceCommitted,
            jvmCompressedClassSpaceUsedBytes = compressedClassUsed,
            jvmCompressedClassSpaceCommittedBytes = compressedClassCommitted,
            jvmCodeCacheUsedBytes = codeCacheUsed,
            jvmCodeCacheCommittedBytes = codeCacheCommitted,
            directBufferUsedBytes = directUsed,
            directBufferCapacityBytes = directCap,
            mappedBufferUsedBytes = mappedUsed,
            jvmThreadCount = threadCount,
            cgroupMemoryCurrentBytes = cgroupCurrent,
            cgroupMemoryMaxBytes = cgroupMax,
            cgroupMemoryPeakBytes = cgroupPeak,
            cgroupAnonBytes = cgroupStat.anonBytes,
            cgroupFileCacheBytes = cgroupStat.fileBytes,
            cgroupInactiveFileBytes = cgroupStat.inactiveFileBytes,
            oldGenGcCount = oldGenGcCount,
            oldGenUsedBytes = oldGenUsed,
            oldGenMaxBytes = oldGenMax,
            oldGenUsedAfterLastGcBytes = oldGenUsedAfterGc
        )
    }

    private fun readLongFromFile(path: String): Long? {
        return try {
            val file = java.io.File(path)
            if (!file.exists() || !file.canRead()) return null
            val raw = file.readText().trim()
            if (raw.isEmpty() || raw.equals("max", ignoreCase = true)) return null
            raw.toLongOrNull()?.takeIf { it > 0L }
        } catch (_: Exception) {
            null
        }
    }

    private fun readCgroupStatBreakdown(): CgroupStatBreakdown {
        val statFile = sequenceOf(
            java.io.File("/sys/fs/cgroup/memory.stat"),
            java.io.File("/sys/fs/cgroup/memory/memory.stat")
        ).firstOrNull { it.exists() && it.canRead() } ?: return CgroupStatBreakdown(null, null, null)

        return try {
            var anon: Long? = null
            var fileCache: Long? = null
            var inactiveFile: Long? = null
            var rssFallback: Long? = null
            var cacheFallback: Long? = null
            var totalInactiveFileFallback: Long? = null
            statFile.forEachLine { line ->
                val parts = line.trim().split(' ', '\t')
                if (parts.size >= 2) {
                    val key = parts[0]
                    val value = parts[1].toLongOrNull()?.coerceAtLeast(0L)
                    if (value != null) {
                        when (key) {
                            "anon" -> anon = value
                            "file" -> fileCache = value
                            "inactive_file" -> inactiveFile = value
                            "rss" -> rssFallback = value
                            "cache" -> cacheFallback = value
                            "total_inactive_file" -> totalInactiveFileFallback = value
                        }
                    }
                }
            }
            CgroupStatBreakdown(
                anonBytes = anon ?: rssFallback,
                fileBytes = fileCache ?: cacheFallback,
                inactiveFileBytes = inactiveFile ?: totalInactiveFileFallback
            )
        } catch (_: Exception) {
            CgroupStatBreakdown(null, null, null)
        }
    }
}

@Service
class CohortBenchmarkService(
    private val redisCacheService: RedisCacheService,
    private val cohortBenchmarkCellRepository: CohortBenchmarkCellRepository,
    private val riotApiRateLimiter: RiotApiRateLimiter,
    private val riotApiService: RiotApiService,
    private val objectMapper: ObjectMapper,
    @Value("\${cohort.network-collection.enabled:false}")
    private val networkCollectionEnabled: Boolean = false,
    private val timeProvider: TimeProvider = SystemTimeProvider(),
    @Value("\${cohort.collector.container-memory-limit-bytes:536870912}")
    private val configuredContainerLimitBytes: Long = DEFAULT_CONTAINER_MEMORY_LIMIT_BYTES,
    @Value("\${cohort.collector.max-memory-utilization-ratio:0.78}")
    private val maxMemoryUtilizationRatio: Double = DEFAULT_MAX_MEMORY_UTILIZATION_RATIO,
    @Value("\${cohort.collector.min-free-memory-bytes:67108864}")
    private val minFreeMemoryBytes: Long = DEFAULT_MIN_FREE_MEMORY_BYTES,
    private val memoryStatsProvider: MemoryStatsProvider = SystemMemoryStatsProvider(),
    @Autowired(required = false)
    private val cohortCollectorCheckpointRepository: CohortCollectorCheckpointRepository? = null,
    @Autowired(required = false)
    private val cohortCellSampleStateRepository: CohortCellSampleStateRepository? = null,
    @Autowired(required = false)
    private val transactionTemplate: org.springframework.transaction.support.TransactionTemplate? = null,
    @Autowired(required = false)
    private val indexedPlayerRepository: IndexedPlayerRepository? = null,
    @Autowired(required = false)
    private val playerSeasonStatsRepository: PlayerSeasonStatsRepository? = null
) {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val lastGcHintAtMs = java.util.concurrent.atomic.AtomicLong(0L)
    private val inMemoryDurableCellStates = java.util.concurrent.ConcurrentHashMap<String, DurableCellSampleStateDto>()
    private val inMemoryGroundedPatchByRegion = java.util.concurrent.ConcurrentHashMap<String, String>()
    private val freshRankedSoloMatchPatchByRegion = java.util.concurrent.ConcurrentHashMap<String, String>()
    /**
     * Per-region exclusive write gate covering full read-modify-write intervals across
     * report recomputation, cache-miss cell repair, collector batches, and exact-ID cached player ingestion.
     *
     * Limitation: This in-memory [java.util.concurrent.atomic.AtomicBoolean] gate only serializes writers
     * within a single-JVM (same-process) deployment; it does not provide distributed multi-instance transaction isolation.
     */
    private val regionWriteGates = java.util.concurrent.ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicBoolean>()
    @Volatile private var cachedDataDragonPatch: String? = null
    @Volatile private var cachedDataDragonPatchExpiresAtMs: Long = 0L
    @Volatile private var lastDataDragonLookupFailureAtMs: Long = 0L

    private val durableSampleStateDbWriteCount = java.util.concurrent.atomic.AtomicLong(0L)
    private val benchmarkCellDbWriteCount = java.util.concurrent.atomic.AtomicLong(0L)
    private val checkpointDbWriteCount = java.util.concurrent.atomic.AtomicLong(0L)
    private val collectorIndexedPlayersUpsertedCount = java.util.concurrent.atomic.AtomicLong(0L)
    private val collectorIndexedPlayersStaleSkippedCount = java.util.concurrent.atomic.AtomicLong(0L)
    private val collectorIndexedPlayersFailureCount = java.util.concurrent.atomic.AtomicLong(0L)

    internal fun tryAcquireRegionWriteGate(region: String): Boolean {
        val normalizedRegion = region.lowercase().trim()
        val gate = regionWriteGates.computeIfAbsent(normalizedRegion) { java.util.concurrent.atomic.AtomicBoolean(false) }
        return gate.compareAndSet(false, true)
    }

    internal fun releaseRegionWriteGate(region: String) {
        val normalizedRegion = region.lowercase().trim()
        regionWriteGates[normalizedRegion]?.set(false)
    }

    internal fun putInMemoryDurableCellStateForTest(state: DurableCellSampleStateDto) {
        val mapKey = durableCellMapKey(state.region, state.patch, state.tier, state.role)
        inMemoryDurableCellStates[mapKey] = state
    }

    internal fun getInMemoryDurableCellStateForTest(region: String, patch: String, tier: String, role: String): DurableCellSampleStateDto? {
        return inMemoryDurableCellStates[durableCellMapKey(region, patch, tier, role)]
    }

    fun getDurableDbWriteCounts(): Map<String, Long> = mapOf(
        "cohortCellSampleStatesWrites" to durableSampleStateDbWriteCount.get(),
        "cohortBenchmarkCellsWrites" to benchmarkCellDbWriteCount.get(),
        "cohortCollectorCheckpointsWrites" to checkpointDbWriteCount.get()
    )

    internal fun getCollectorParticipantIndexingCounts(): Map<String, Long> = mapOf(
        "collectorIndexedPlayersUpserted" to collectorIndexedPlayersUpsertedCount.get(),
        "collectorIndexedPlayersStaleSkipped" to collectorIndexedPlayersStaleSkippedCount.get(),
        "collectorIndexedPlayersFailures" to collectorIndexedPlayersFailureCount.get()
    )

    /**
     * Upserts searchable participant identities from matches already resolved during collector execution
     * using the exact same bounded (`<= 20` matches, `<= 200` players) newer-only `lastSeenAt` helper
     * used by profile refresh (`PlayerCacheService.indexPlayersFromMatches`).
     *
     * Failure isolation & cancellation contract:
     * - Rethrows [kotlinx.coroutines.CancellationException] immediately so coroutine cancellation is preserved.
     * - Isolates any database/runtime failure in `indexed_players` so benchmark cell persistence,
     *   collector checkpoint persistence, and collector session health (`lastStopReason`) are never aborted.
     */
    internal fun indexResolvedCollectorMatchesSafely(
        matches: List<MatchDto>,
        region: String
    ): com.pride.summoner_searcher_api.repository.ParticipantBatchIndexingOutcome {
        val repo = indexedPlayerRepository ?: return com.pride.summoner_searcher_api.repository.ParticipantBatchIndexingOutcome()
        if (matches.isEmpty()) return com.pride.summoner_searcher_api.repository.ParticipantBatchIndexingOutcome()
        return try {
            val outcome = repo.indexParticipantsFromMatchesBounded(
                matches = matches,
                region = region,
                fallbackNowEpochMilli = timeProvider.now(),
                transactionTemplate = transactionTemplate,
                maxMatches = com.pride.summoner_searcher_api.repository.MAX_MATCHES_FOR_PARTICIPANT_INDEXING,
                maxPlayersPerBatch = com.pride.summoner_searcher_api.repository.MAX_INDEXED_PLAYERS_PER_BATCH
            )
            if (outcome.upsertedCount > 0L) {
                collectorIndexedPlayersUpsertedCount.addAndGet(outcome.upsertedCount)
            }
            if (outcome.staleSkippedCount > 0L) {
                collectorIndexedPlayersStaleSkippedCount.addAndGet(outcome.staleSkippedCount)
            }
            outcome
        } catch (e: kotlinx.coroutines.CancellationException) {
            throw e
        } catch (e: Exception) {
            collectorIndexedPlayersFailureCount.incrementAndGet()
            logger.warn(
                "[CohortBenchmark] Non-fatal participant identity indexing failure for region={} (isolated from benchmark/checkpoint/session): {}",
                region,
                e.message
            )
            com.pride.summoner_searcher_api.repository.ParticipantBatchIndexingOutcome()
        }
    }


    companion object {
        const val SOLO_QUEUE_ID = 420
        const val MIN_GAME_DURATION_SECONDS = 600L
        const val MAX_SCAN_KEYS_PER_NAMESPACE = 500
        const val PROFILE_SCAN_CHUNK_SIZE = 10
        const val SNAPSHOT_SCAN_CHUNK_SIZE = 25
        const val MATCH_SCAN_CHUNK_SIZE = 10
        const val MAX_IN_MEMORY_PARTICIPANT_SAMPLES = 6_000
        /**
         * Per-cell distinct player cap (`250` players = 5x the `50`-player quality gate, and up to
         * `2,500` games = 12.5x the `200`-game quality gate).
         * Bounds `samples_json` to <= 2,500 de-identified sample records (~820 KB max per cell) and
         * bounds 30-cell memory footprint inside the 512 MB container while achieving nonparametric
         * median standard error ~1.253*sigma/sqrt(250) ~= 0.079*sigma. Existing players among the 250
         * continue to refresh their 10 newest games on the patch.
         */
        const val MAX_PLAYERS_PER_DURABLE_CELL_STATE = 250
        const val MAX_SEEN_MATCH_HASHES_PER_CELL = 2_500
        /**
         * Batches Postgres `cohort_cell_sample_states`, `cohort_benchmark_cells`, and checkpoint writes
         * to flush at most once every N = 10 processed players or once at the end of a productive batch,
         * eliminating per-player `samples_json` write amplification.
         */
        const val DURABLE_CELL_FLUSH_PLAYER_INTERVAL = 10
        const val EXTERNAL_PATCH_CACHE_TTL_MS = 30L * 60L * 1000L
        const val EXTERNAL_PATCH_FAILURE_COOLDOWN_MS = 60_000L
        private val EXTERNAL_PATCH_REDIS_TTL = Duration.ofMinutes(30)
        private const val EXTERNAL_PATCH_REDIS_KEY = "cohort:patch:external:ddragon"
        const val STOP_REASON_NON_CURRENT_PATCH_REFUSED = "NON_CURRENT_PATCH_REFUSED"
        const val GROUNDED_PATCH_SOURCE_LABEL = "GROUNDED_CURRENT_PATCH_STORE"
        const val MAX_CHECKPOINT_PROCESSED_PUUIDS = 5_000
        const val MAX_CHECKPOINT_PROCESSED_MATCH_IDS = 10_000
        const val MAX_CHECKPOINT_PENDING_PUUIDS = 500
        const val MAX_EXPLICIT_SEED_PUUIDS = 25
        const val MAX_CANDIDATE_PUUID_LENGTH = 250
        const val DEFAULT_CONTAINER_MEMORY_LIMIT_BYTES = 536_870_912L // 512 MB Render container cap
        const val DEFAULT_MAX_MEMORY_UTILIZATION_RATIO = 0.78
        const val DEFAULT_MIN_FREE_MEMORY_BYTES = 67_108_864L // 64 MB minimum free headroom
        const val UNCOMMITTED_HEAP_GC_TRIGGER_BYTES = 33_554_432L // 32 MiB unused committed heap
        val ELIGIBLE_ROLES = setOf("TOP", "MIDDLE", "BOTTOM")
        val ALLOWED_REGIONS = setOf(
            "euw1", "na1", "kr", "eun1", "br1", "jp1", "la1", "la2",
            "oc1", "tr1", "ru", "ph2", "sg2", "th2", "tw2", "vn2", "me1"
        )
        private val PATCH_REGEX = Regex("^\\d{1,2}\\.\\d{1,2}$")
        val TIER_ORDER = listOf(
            "IRON", "BRONZE", "SILVER", "GOLD", "PLATINUM",
            "EMERALD", "DIAMOND", "MASTER", "GRANDMASTER", "CHALLENGER"
        )
        val MAX_RANK_SNAPSHOT_AGE: Duration = Duration.ofDays(7)
        val MAX_MATCH_AGE: Duration = Duration.ofDays(14)
        val MAX_MATCH_TO_SNAPSHOT_SKEW: Duration = Duration.ofDays(7)
        private val BENCHMARK_CACHE_TTL = Duration.ofHours(24)
        private val REPORT_CACHE_TTL = Duration.ofMinutes(15)
        private val RECOMPUTE_GUARD_TTL = Duration.ofMinutes(5)
        private val MATCH_CACHE_TTL = Duration.ofDays(7)
        private val COLLECTOR_LOCK_TTL = Duration.ofMinutes(10)
        val REQUIRED_COLLECTOR_ENDPOINTS = setOf(
            "league-v4-entries-by-puuid",
            "match-v5-ids-by-puuid",
            "match-v5-match-by-id"
        )
    }

    /**
     * Read-only raw memory sample used by per-session memory series instrumentation.
     * Never calls System.gc() and never alters GC hint cooldown state.
     */
    fun sampleRawMemoryStats(): RawMemorySample = memoryStatsProvider.sample()

    /**
     * Evaluates live JVM heap + Linux container cgroup memory headroom against the 512MB container cap.
     * Triggers a rate-limited GC hint (max once per 10s) when near the cap or when unused committed heap
     * exceeds [UNCOMMITTED_HEAP_GC_TRIGGER_BYTES] (32 MiB) so SerialGC with `-Xms32m -XX:MaxHeapFreeRatio=25 -XX:-ShrinkHeapInSteps`
     * returns unused committed heap pages to the OS before utilization reaches 78%.
     */
    fun getMemoryHeadroomSnapshot(allowGcHintOnPressure: Boolean = true): MemoryHeadroomSnapshotDto {
        val nowMs = timeProvider.now()
        val raw = memoryStatsProvider.sample()
        val snap = buildMemoryHeadroomSnapshot(raw, Instant.ofEpochMilli(nowMs))
        val shouldHintGc = !snap.hasHeadroomForLowPriority ||
            snap.effectiveUtilizationRatio >= 0.70 ||
            snap.jvmHeapUnusedCommittedBytes >= UNCOMMITTED_HEAP_GC_TRIGGER_BYTES
        if (shouldHintGc && allowGcHintOnPressure) {
            val prevGc = lastGcHintAtMs.get()
            if (nowMs - prevGc >= 10_000L && lastGcHintAtMs.compareAndSet(prevGc, nowMs)) {
                System.gc()
                val afterGc = memoryStatsProvider.sample()
                return buildMemoryHeadroomSnapshot(afterGc, Instant.ofEpochMilli(timeProvider.now()))
            }
        }
        return snap
    }

    private fun buildMemoryHeadroomSnapshot(raw: RawMemorySample, measuredAt: Instant): MemoryHeadroomSnapshotDto {
        val safeContainerCap = configuredContainerLimitBytes.coerceAtLeast(1L)
        val safeHeapMax = raw.jvmHeapMaxBytes.coerceAtLeast(1L)
        val safeHeapUsed = raw.jvmHeapUsedBytes.coerceAtLeast(0L)
        val safeHeapCommitted = raw.jvmHeapCommittedBytes.coerceAtLeast(safeHeapUsed)
        val unusedCommittedHeap = (safeHeapCommitted - safeHeapUsed).coerceAtLeast(0L)
        val safeNonHeapUsed = raw.jvmNonHeapUsedBytes.coerceAtLeast(0L)
        val safeDirectUsed = raw.directBufferUsedBytes.coerceAtLeast(0L)

        // Use cgroup container utilization only when running inside a bounded container cgroup (<= 2GB max)
        val isBoundedContainerCgroup = raw.cgroupMemoryMaxBytes != null &&
            raw.cgroupMemoryMaxBytes in 1L..2_147_483_648L &&
            raw.cgroupMemoryCurrentBytes != null &&
            raw.cgroupMemoryCurrentBytes > 0L

        val effectiveLimitBytes = if (isBoundedContainerCgroup) {
            minOf(safeContainerCap, raw.cgroupMemoryMaxBytes!!)
        } else {
            minOf(safeContainerCap, safeHeapMax)
        }

        val effectiveUsedBytes = if (isBoundedContainerCgroup) {
            maxOf(raw.cgroupMemoryCurrentBytes!!, safeHeapUsed)
        } else {
            safeHeapUsed
        }

        val estimatedNativeResidual = if (raw.cgroupMemoryCurrentBytes != null && raw.cgroupMemoryCurrentBytes > 0L) {
            (raw.cgroupMemoryCurrentBytes - safeHeapCommitted - safeNonHeapUsed - safeDirectUsed).coerceAtLeast(0L)
        } else {
            0L
        }

        val heapRatio = round4(safeHeapUsed.toDouble() / safeHeapMax.toDouble())
        val containerRatio = if (isBoundedContainerCgroup) {
            round4(raw.cgroupMemoryCurrentBytes!!.toDouble() / effectiveLimitBytes.coerceAtLeast(1L).toDouble())
        } else {
            round4(safeHeapUsed.toDouble() / effectiveLimitBytes.coerceAtLeast(1L).toDouble())
        }
        val effectiveRatio = maxOf(heapRatio, containerRatio)

        val freeHeapBytes = (safeHeapMax - safeHeapUsed).coerceAtLeast(0L)
        val freeContainerBytes = (effectiveLimitBytes - effectiveUsedBytes).coerceAtLeast(0L)
        val estimatedFree = minOf(freeHeapBytes, freeContainerBytes)

        val clampedMaxRatio = maxMemoryUtilizationRatio.coerceIn(0.10, 0.98)
        val clampedMinFree = minFreeMemoryBytes.coerceAtLeast(0L)
        val hasHeadroom = effectiveRatio < clampedMaxRatio && estimatedFree >= clampedMinFree

        return MemoryHeadroomSnapshotDto(
            measuredAt = measuredAt,
            memoryMeasurementSource = if (isBoundedContainerCgroup) "CGROUP_CONTAINER_AND_JVM" else "JVM_HEAP",
            configuredContainerLimitBytes = safeContainerCap,
            cgroupMemoryCurrentBytes = raw.cgroupMemoryCurrentBytes,
            cgroupMemoryMaxBytes = raw.cgroupMemoryMaxBytes,
            jvmHeapUsedBytes = safeHeapUsed,
            jvmHeapCommittedBytes = safeHeapCommitted,
            jvmHeapUnusedCommittedBytes = unusedCommittedHeap,
            jvmHeapMaxBytes = safeHeapMax,
            jvmNonHeapUsedBytes = safeNonHeapUsed,
            jvmMetaspaceUsedBytes = raw.jvmMetaspaceUsedBytes.coerceAtLeast(0L),
            jvmMetaspaceCommittedBytes = raw.jvmMetaspaceCommittedBytes.coerceAtLeast(0L),
            jvmCompressedClassSpaceUsedBytes = raw.jvmCompressedClassSpaceUsedBytes.coerceAtLeast(0L),
            jvmCompressedClassSpaceCommittedBytes = raw.jvmCompressedClassSpaceCommittedBytes.coerceAtLeast(0L),
            jvmCodeCacheUsedBytes = raw.jvmCodeCacheUsedBytes.coerceAtLeast(0L),
            jvmCodeCacheCommittedBytes = raw.jvmCodeCacheCommittedBytes.coerceAtLeast(0L),
            directBufferUsedBytes = safeDirectUsed,
            directBufferCapacityBytes = raw.directBufferCapacityBytes.coerceAtLeast(0L),
            mappedBufferUsedBytes = raw.mappedBufferUsedBytes.coerceAtLeast(0L),
            jvmThreadCount = raw.jvmThreadCount.coerceAtLeast(0),
            estimatedNativeResidualBytes = estimatedNativeResidual,
            effectiveMemoryUsedBytes = effectiveUsedBytes,
            effectiveMemoryLimitBytes = effectiveLimitBytes,
            jvmHeapUtilizationRatio = heapRatio,
            containerUtilizationRatio = containerRatio,
            effectiveUtilizationRatio = effectiveRatio,
            maxAllowedUtilizationRatio = clampedMaxRatio,
            minRequiredFreeBytes = clampedMinFree,
            estimatedFreeHeadroomBytes = estimatedFree,
            hasHeadroomForLowPriority = hasHeadroom,
            nearCapStopTriggered = !hasHeadroom,
            scanKeyCapPerNamespace = MAX_SCAN_KEYS_PER_NAMESPACE,
            profileScanChunkSize = PROFILE_SCAN_CHUNK_SIZE,
            snapshotScanChunkSize = SNAPSHOT_SCAN_CHUNK_SIZE,
            matchScanChunkSize = MATCH_SCAN_CHUNK_SIZE,
            maxInMemoryParticipantSamples = MAX_IN_MEMORY_PARTICIPANT_SAMPLES
        )
    }

    private fun round4(value: Double): Double = (value * 10_000.0).roundToLong() / 10_000.0

    private data class RankSnapshot(
        val puuid: String,
        val tier: String,
        val snapshotAt: Instant
    )

    private data class ParticipantSample(
        val matchId: String,
        val puuid: String,
        val tier: String,
        val role: String,
        val gameCreation: Long,
        val rankSnapshotAt: Instant,
        val laneCsAt10: Double?,
        val laneOnlyCsPerMin: Double?,
        val totalCsPerMinWithCamps: Double?,
        val timelineTotalCsAt10WithCamps: Double?,
        val goldPerMin: Double?,
        val damagePerMin: Double?,
        val visionScorePerMin: Double?,
        val killParticipation: Double?,
        val deathsPerGame: Double?,
        val timeSpentDeadShare: Double?
    )

    @com.fasterxml.jackson.annotation.JsonIgnoreProperties(ignoreUnknown = true)
    data class DeidentifiedMetricSampleDto(
        val matchIdHash: String = "",
        val playerHash: String = "",
        val gameCreation: Long = 0L,
        val rankSnapshotEpochMilli: Long = 0L,
        val laneCsAt10: Double? = null,
        val laneOnlyCsPerMin: Double? = null,
        val totalCsPerMinWithCamps: Double? = null,
        val timelineTotalCsAt10WithCamps: Double? = null,
        val goldPerMin: Double? = null,
        val damagePerMin: Double? = null,
        val visionScorePerMin: Double? = null,
        val killParticipation: Double? = null,
        val deathsPerGame: Double? = null,
        val timeSpentDeadShare: Double? = null
    )

    @com.fasterxml.jackson.annotation.JsonIgnoreProperties(ignoreUnknown = true)
    data class DurableCellSampleStateDto(
        val region: String = "euw1",
        val patch: String = "",
        val queueId: Int = SOLO_QUEUE_ID,
        val tier: String = "",
        val role: String = "",
        val maxGamesPerPlayerCap: Int = CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER,
        val excludedOverPlayerCapGames: Int = 0,
        val seenMatchIdHashes: Set<String> = emptySet(),
        val samplesByPlayerHash: Map<String, List<DeidentifiedMetricSampleDto>> = emptyMap(),
        val updatedAtEpochMilli: Long = 0L
    )

    /**
     * Public-safe, cached and recompute-guarded report endpoint entrypoint.
     * - Validates [region] and optional [targetPatch] before touching Redis.
     * - Enforces the single grounded current patch source: refuses non-current [targetPatch] requests.
     * - Serves cached report (`cohort:report:{region}:{patch}`) with zero Redis scans and zero DB writes
     *   while hydrating cells from the durable Postgres store if empty.
     * - Guards cache-miss recomputation with a cooldown lock (`lock:cohort:report:{region}:{patch}`) so
     *   public `GET` requests can never trigger unbounded or repeated scans/persistence.
     */
    fun getPublicCohortReport(
        region: String,
        targetPatch: String? = null
    ): CohortExtractionReportDto {
        val normalizedRegion = region.lowercase().trim()
        val now = Instant.ofEpochMilli(timeProvider.now())
        if (normalizedRegion !in ALLOWED_REGIONS) {
            return buildEmptyGuardedReport(
                region = normalizedRegion,
                now = now,
                reportSource = "INVALID_REGION",
                note = "Unsupported region '$normalizedRegion'; no Redis scan executed."
            )
        }

        val cleanPatch = targetPatch?.trim()?.takeIf { it.isNotBlank() }
        if (cleanPatch != null && !PATCH_REGEX.matches(cleanPatch)) {
            return buildEmptyGuardedReport(
                region = normalizedRegion,
                now = now,
                reportSource = "INVALID_PATCH_FORMAT",
                note = "Invalid patch parameter '$cleanPatch' (expected major.minor); no Redis scan executed."
            )
        }

        val groundedPatch = resolveGroundedCurrentPatch(normalizedRegion, allowLightRedisMatchProbe = false)
        if (cleanPatch != null && groundedPatch != null && cleanPatch != groundedPatch) {
            return buildEmptyGuardedReport(
                region = normalizedRegion,
                now = now,
                reportSource = STOP_REASON_NON_CURRENT_PATCH_REFUSED,
                note = "Refused non-current patch '$cleanPatch' for region '$normalizedRegion': grounded current patch is '$groundedPatch' (source=$GROUNDED_PATCH_SOURCE_LABEL)."
            )
        }

        val rKey = reportCacheKey(normalizedRegion, cleanPatch)
        val cachedReport = redisCacheService.get(rKey, CohortExtractionReportDto::class.java)
        if (cachedReport != null) {
            val freshVerification = riotApiRateLimiter.getVerificationSnapshot(
                region = normalizedRegion,
                networkCollectionEnabled = networkCollectionEnabled
            )
            return cachedReport.copy(
                reportSource = "CACHED_REPORT",
                rateLimitVerification = freshVerification,
                memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false)
            )
        }

        if (isCollectorProcessLockHeld(normalizedRegion) || !tryAcquireRegionWriteGate(normalizedRegion)) {
            return buildGuardedCooldownFallbackReport(
                normalizedRegion = normalizedRegion,
                cleanPatch = cleanPatch,
                groundedPatch = groundedPatch,
                now = now,
                holdsRegionGate = false
            )
        }

        try {
            val guardKey = recomputeGuardLockKey(normalizedRegion, cleanPatch)
            val acquiredGuard = redisCacheService.setIfAbsent(guardKey, "LOCKED", RECOMPUTE_GUARD_TTL)
            if (!acquiredGuard) {
                return buildGuardedCooldownFallbackReport(
                    normalizedRegion = normalizedRegion,
                    cleanPatch = cleanPatch,
                    groundedPatch = groundedPatch,
                    now = now,
                    holdsRegionGate = true
                )
            }

            val freshReport = extractCachedCohortsAndReportInternal(
                region = normalizedRegion,
                targetPatch = cleanPatch,
                maxGamesPerPlayer = CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER
            )
            try {
                redisCacheService.set(rKey, freshReport, REPORT_CACHE_TTL)
                if (cleanPatch == null && freshReport.inventory.selectedTargetPatch != null) {
                    redisCacheService.set(
                        reportCacheKey(normalizedRegion, freshReport.inventory.selectedTargetPatch),
                        freshReport,
                        REPORT_CACHE_TTL
                    )
                }
            } catch (e: Exception) {
                logger.warn("Failed to cache cohort report for {}: {}", normalizedRegion, e.message)
            }
            return freshReport
        } finally {
            releaseRegionWriteGate(normalizedRegion)
        }
    }

    private fun buildGuardedCooldownFallbackReport(
        normalizedRegion: String,
        cleanPatch: String?,
        groundedPatch: String?,
        now: Instant,
        holdsRegionGate: Boolean,
        note: String = "Recompute cooldown active for region '$normalizedRegion'; serving persisted de-identified cells with zero Redis scans and zero DB writes."
    ): CohortExtractionReportDto {
        val persistedCells = getPersistedCohortCellsInternal(normalizedRegion, cleanPatch, holdsRegionGate = holdsRegionGate)
        val fallbackPatch = cleanPatch ?: groundedPatch ?: persistedCells.firstOrNull()?.patch
        return CohortExtractionReportDto(
            reportSource = "GUARDED_COOLDOWN_FALLBACK",
            inventory = CohortCacheInventoryDto(
                region = normalizedRegion,
                scannedAt = now,
                scanKeyCapPerNamespace = MAX_SCAN_KEYS_PER_NAMESPACE,
                maxRankSnapshotAgeHours = MAX_RANK_SNAPSHOT_AGE.toHours(),
                maxMatchAgeHours = MAX_MATCH_AGE.toHours(),
                maxMatchToSnapshotSkewHours = MAX_MATCH_TO_SNAPSHOT_SKEW.toHours(),
                cachedProfileCount = 0,
                profilesWithSoloQueueRankSnapshot = 0,
                cachedChallengerLeaderboardPlayers = 0,
                totalDistinctRankedPlayersInCache = 0,
                ranksByTier = emptyMap(),
                cachedMatchCount = 0,
                cachedTimelineCount = 0,
                matchesByPatch = emptyMap(),
                latestCachedPatch = fallbackPatch,
                selectedTargetPatch = fallbackPatch,
                patchSelectionSource = if (cleanPatch != null) "EXPLICIT_TARGET_PATCH" else "PERSISTED_CACHE_FALLBACK",
                soloQueue420MatchesOnTargetPatch = 0,
                excludedNonSoloQueueMatches = 0,
                excludedMissingGameVersionMatches = 0,
                excludedOtherPatchMatches = 0,
                excludedShortOrRemakeMatches = 0,
                topMidBotParticipantCandidates = 0,
                excludedOtherRoleParticipants = 0,
                participantsWithRankSnapshot = 0,
                participantsWithoutRankSnapshot = 0,
                deduplicatedParticipantEntries = 0,
                excludedOverPlayerCapSamples = persistedCells.sumOf { it.excludedOverPlayerCapGames },
                eligibleCohortSamples = persistedCells.sumOf { it.eligibleGames },
                distinctEligibleCohortPlayers = persistedCells.sumOf { it.distinctPlayers },
                cellsTotal = persistedCells.size,
                cellsPassingQualityGate = persistedCells.count { it.passesQualityGate }
            ),
            rateLimitVerification = riotApiRateLimiter.getVerificationSnapshot(
                region = normalizedRegion,
                networkCollectionEnabled = networkCollectionEnabled
            ),
            memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
            cells = persistedCells,
            methodologyNotes = listOf(note)
        )
    }

    /**
     * Bounded, streaming, non-accumulating cache-only cohort extraction, inventory, and aggregation for [region].
     * - Makes ZERO Riot API calls.
     * - Streams profiles in chunks of [PROFILE_SCAN_CHUNK_SIZE] (20), rank snapshots in chunks of [SNAPSHOT_SCAN_CHUNK_SIZE] (50),
     *   and matches in chunks of [MATCH_SCAN_CHUNK_SIZE] (25) WITHOUT `.flatMap` accumulation across chunks, so full DTOs
     *   are immediately eligible for GC after each small chunk.
     * - Never bulk-loads `MatchTimelineDto` maps into heap; timelines are only fetched one-at-a-time on demand if an eligible
     *   participant lacks `challenges.laneMinionsFirst10Minutes`.
     */
    fun extractCachedCohortsAndReport(
        region: String = "euw1",
        targetPatch: String? = null,
        maxGamesPerPlayer: Int = CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER
    ): CohortExtractionReportDto {
        val normalizedRegion = region.lowercase().trim()
        if (!tryAcquireRegionWriteGate(normalizedRegion)) {
            val cleanPatch = targetPatch?.trim()?.takeIf { it.isNotBlank() }
            val groundedPatch = resolveGroundedCurrentPatch(normalizedRegion, allowLightRedisMatchProbe = false)
            return buildGuardedCooldownFallbackReport(
                normalizedRegion = normalizedRegion,
                cleanPatch = cleanPatch,
                groundedPatch = groundedPatch,
                now = Instant.ofEpochMilli(timeProvider.now()),
                holdsRegionGate = false,
                note = "Concurrent cohort write active in-process for region '$normalizedRegion'; serving persisted de-identified cells with zero Redis scans and zero DB writes."
            )
        }
        return try {
            extractCachedCohortsAndReportInternal(
                region = region,
                targetPatch = targetPatch,
                maxGamesPerPlayer = maxGamesPerPlayer
            )
        } finally {
            releaseRegionWriteGate(normalizedRegion)
        }
    }

    private fun extractCachedCohortsAndReportInternal(
        region: String = "euw1",
        targetPatch: String? = null,
        maxGamesPerPlayer: Int = CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER
    ): CohortExtractionReportDto {
        val normalizedRegion = region.lowercase().trim()
        val effectiveCap = maxGamesPerPlayer.coerceAtLeast(1)
        val scannedAt = Instant.ofEpochMilli(timeProvider.now())
        val minSnapshotInstant = scannedAt.minus(MAX_RANK_SNAPSHOT_AGE)
        val maxFutureSkewInstant = scannedAt.plus(Duration.ofHours(2))
        val minMatchInstant = scannedAt.minus(MAX_MATCH_AGE)

        // 1. Bounded streaming scan of cached player profiles (chunks of 20, zero cross-chunk accumulation)
        val rankSnapshotsByPuuid = mutableMapOf<String, RankSnapshot>()
        val profileKeys = redisCacheService.scanKeys(
            pattern = "player:profile:$normalizedRegion:*",
            maxKeys = MAX_SCAN_KEYS_PER_NAMESPACE
        )
        var profilesWithSoloQueueRank = 0
        var excludedStaleRankSnapshots = 0

        for (chunk in profileKeys.chunked(PROFILE_SCAN_CHUNK_SIZE)) {
            val chunkProfiles = redisCacheService.multiGet(chunk, SummonerProfileDto::class.java)
            for ((_, profile) in chunkProfiles) {
                if (profile == null) continue
                val puuid = profile.puuid?.takeIf { it.isNotBlank() } ?: continue
                val rank = profile.soloQueueRank ?: continue
                val tier = rank.tier?.uppercase()?.trim()?.takeIf { it.isNotBlank() } ?: continue
                if (rank.queueType != null && rank.queueType != "RANKED_SOLO_5x5") continue
                val snapshotAt = profile.lastRefreshed ?: continue
                if (snapshotAt.isBefore(minSnapshotInstant) || snapshotAt.isAfter(maxFutureSkewInstant)) {
                    excludedStaleRankSnapshots++
                    continue
                }
                profilesWithSoloQueueRank++

                val existing = rankSnapshotsByPuuid[puuid]
                if (existing == null || snapshotAt.isAfter(existing.snapshotAt)) {
                    rankSnapshotsByPuuid[puuid] = RankSnapshot(
                        puuid = puuid,
                        tier = tier,
                        snapshotAt = snapshotAt
                    )
                }
            }
        }

        // Also stream compact cohort rank snapshot keys (chunks of 50, zero cross-chunk accumulation)
        val snapshotKeys = redisCacheService.scanKeys(
            pattern = "cohort:rank:snapshot:$normalizedRegion:*",
            maxKeys = MAX_SCAN_KEYS_PER_NAMESPACE
        )
        for (chunk in snapshotKeys.chunked(SNAPSHOT_SCAN_CHUNK_SIZE)) {
            val chunkSnapshots = redisCacheService.multiGet(chunk, CohortRankSnapshotDto::class.java)
            for ((_, snap) in chunkSnapshots) {
                if (snap == null) continue
                val puuid = snap.puuid.takeIf { it.isNotBlank() } ?: continue
                if (snap.queueType != "RANKED_SOLO_5x5") continue
                val tier = snap.tier.uppercase().trim().takeIf { it.isNotBlank() } ?: continue
                val snapshotAt = snap.snapshotAt
                if (snapshotAt.isBefore(minSnapshotInstant) || snapshotAt.isAfter(maxFutureSkewInstant)) {
                    excludedStaleRankSnapshots++
                    continue
                }
                val existing = rankSnapshotsByPuuid[puuid]
                if (existing == null || snapshotAt.isAfter(existing.snapshotAt)) {
                    rankSnapshotsByPuuid[puuid] = RankSnapshot(
                        puuid = puuid,
                        tier = tier,
                        snapshotAt = snapshotAt
                    )
                }
            }
        }

        // Also scan Challenger leaderboard cache keys for the region (bounded)
        val leaderboardKeys = (
            redisCacheService.scanKeys(
                pattern = "leaderboard:$normalizedRegion:*",
                maxKeys = 50
            ) +
                listOf(
                    "leaderboard:$normalizedRegion::RANKED_SOLO_5x5",
                    "leaderboard:$normalizedRegion:RANKED_SOLO_5x5"
                )
            ).distinct()

        var challengerLeaderboardPlayers = 0
        for (lbKey in leaderboardKeys) {
            val cachedLb = redisCacheService.get(lbKey, CachedLeaderboardDto::class.java) ?: continue
            val snapshotAt = cachedLb.lastRefreshed ?: continue
            val queue = cachedLb.leaderboard?.queue
            if (queue != null && queue != "RANKED_SOLO_5x5") continue
            if (snapshotAt.isBefore(minSnapshotInstant) || snapshotAt.isAfter(maxFutureSkewInstant)) {
                excludedStaleRankSnapshots += cachedLb.leaderboard?.entries?.size ?: 0
                continue
            }
            val lbTier = cachedLb.leaderboard?.tier?.uppercase()?.trim()?.takeIf { it.isNotBlank() } ?: "CHALLENGER"
            for (entry in cachedLb.leaderboard?.entries.orEmpty()) {
                val puuid = entry.puuid?.takeIf { it.isNotBlank() } ?: continue
                challengerLeaderboardPlayers++
                val existing = rankSnapshotsByPuuid[puuid]
                if (existing == null || snapshotAt.isAfter(existing.snapshotAt)) {
                    rankSnapshotsByPuuid[puuid] = RankSnapshot(
                        puuid = puuid,
                        tier = lbTier,
                        snapshotAt = snapshotAt
                    )
                }
            }
        }

        val ranksByTier = rankSnapshotsByPuuid.values
            .groupingBy { it.tier }
            .eachCount()
            .toSortedMap(compareBy { tierIndex(it) })

        // 2. Bounded single-pass streaming scan of cached matches in chunks of 25 (zero full-list accumulation)
        val matchKeys = redisCacheService.scanKeys(
            pattern = "match:$normalizedRegion:*",
            maxKeys = MAX_SCAN_KEYS_PER_NAMESPACE
        )
        val timelineKeys = redisCacheService.scanKeys(
            pattern = "timeline:$normalizedRegion:*",
            maxKeys = MAX_SCAN_KEYS_PER_NAMESPACE
        )
        val timelineKeySet = timelineKeys.toHashSet()

        val cleanTargetPatch = targetPatch?.trim()?.takeIf { it.isNotBlank() }
        val matchesByPatchCounts = mutableMapOf<String, Int>()
        val soloQueueMatchesByPatch = mutableMapOf<String, Int>()
        var cachedMatchCount = 0
        var highestSoloPatchSeen: String? = null

        var soloQueue420MatchesOnTargetPatch = 0
        var excludedNonSoloQueueMatches = 0
        var excludedMissingGameVersionMatches = 0
        var excludedOtherPatchMatches = 0
        var excludedShortOrRemakeMatches = 0
        var excludedStaleOrUnboundedMatches = 0
        var topMidBotParticipantCandidates = 0
        var excludedOtherRoleParticipants = 0
        var participantsWithRankSnapshot = 0
        var participantsWithoutRankSnapshot = 0
        var excludedParticipantsOutsideSnapshotWindow = 0
        var deduplicatedParticipantEntries = 0

        val seenMatchPuuid = mutableSetOf<Pair<String, String>>()
        val candidateSamples = mutableListOf<ParticipantSample>()

        for (chunk in matchKeys.chunked(MATCH_SCAN_CHUNK_SIZE)) {
            val chunkMatches = redisCacheService.multiGet(chunk, MatchDto::class.java).values.filterNotNull()
            cachedMatchCount += chunkMatches.size

            for (match in chunkMatches) {
                val info = match.info ?: continue
                val patch = extractMajorMinorPatch(info.gameVersion)
                if (patch != null) {
                    matchesByPatchCounts[patch] = (matchesByPatchCounts[patch] ?: 0) + 1
                    if (info.queueId == SOLO_QUEUE_ID) {
                        soloQueueMatchesByPatch[patch] = (soloQueueMatchesByPatch[patch] ?: 0) + 1
                    }
                }

                if (info.queueId != SOLO_QUEUE_ID) {
                    excludedNonSoloQueueMatches++
                    continue
                }
                if (patch == null) {
                    excludedMissingGameVersionMatches++
                    continue
                }

                val activePatch: String = if (cleanTargetPatch != null) {
                    cleanTargetPatch
                } else {
                    val prevBest = highestSoloPatchSeen
                    if (prevBest == null) {
                        highestSoloPatchSeen = patch
                        patch
                    } else {
                        val cmp = patchComparator.compare(patch, prevBest)
                        if (cmp > 0) {
                            // Found a newer Solo Queue patch in stream: fold prior patch's 420 matches into excludedOtherPatchMatches
                            // and discard prior patch's in-memory candidate samples so only the latest patch is retained.
                            val priorPatchMatchCount = soloQueueMatchesByPatch[prevBest] ?: 0
                            excludedOtherPatchMatches += priorPatchMatchCount
                            soloQueue420MatchesOnTargetPatch = 0
                            excludedShortOrRemakeMatches = 0
                            excludedStaleOrUnboundedMatches = 0
                            topMidBotParticipantCandidates = 0
                            excludedOtherRoleParticipants = 0
                            participantsWithRankSnapshot = 0
                            participantsWithoutRankSnapshot = 0
                            excludedParticipantsOutsideSnapshotWindow = 0
                            deduplicatedParticipantEntries = 0
                            seenMatchPuuid.clear()
                            candidateSamples.clear()
                            highestSoloPatchSeen = patch
                            patch
                        } else {
                            prevBest
                        }
                    }
                }

                if (patch != activePatch) {
                    excludedOtherPatchMatches++
                    continue
                }

                val durationSeconds = info.gameDuration ?: 0L
                val isRemakeOrEarlySurrender = durationSeconds < MIN_GAME_DURATION_SECONDS ||
                    info.participants.any { it.gameEndedInEarlySurrender == true || it.teamEarlySurrendered == true }
                if (isRemakeOrEarlySurrender) {
                    excludedShortOrRemakeMatches++
                    continue
                }

                val gameCreation = info.gameCreation ?: 0L
                if (gameCreation <= 0L) {
                    excludedStaleOrUnboundedMatches++
                    continue
                }
                val matchPlayedAt = Instant.ofEpochMilli(gameCreation)
                if (matchPlayedAt.isBefore(minMatchInstant) || matchPlayedAt.isAfter(maxFutureSkewInstant)) {
                    excludedStaleOrUnboundedMatches++
                    continue
                }

                soloQueue420MatchesOnTargetPatch++
                val matchId = match.metadata?.matchId?.takeIf { it.isNotBlank() }
                    ?: info.gameId?.let { "${normalizedRegion.uppercase()}_$it" }
                    ?: continue
                val durationMinutes = durationSeconds.toDouble() / 60.0
                var lazyTimelineLoaded = false
                var lazyTimeline: MatchTimelineDto? = null
                var lazyFrameAt10m: TimelineFrameDto? = null

                val teamKillsByTeamId = info.participants
                    .groupBy { it.teamId ?: 0 }
                    .mapValues { (_, plist) -> plist.sumOf { it.kills ?: 0 } }

                for (participant in info.participants) {
                    val role = resolveNormalizedRole(participant)
                    if (role !in ELIGIBLE_ROLES) {
                        excludedOtherRoleParticipants++
                        continue
                    }
                    topMidBotParticipantCandidates++

                    val puuid = participant.puuid?.takeIf { it.isNotBlank() }
                    if (puuid == null) {
                        participantsWithoutRankSnapshot++
                        continue
                    }

                    // Never invent or infer historical rank when a participant has no fresh timestamped rank snapshot
                    val rankSnapshot = rankSnapshotsByPuuid[puuid]
                    if (rankSnapshot == null) {
                        participantsWithoutRankSnapshot++
                        continue
                    }

                    // Bound match timestamp proximity to rank snapshot so current rank is never projected onto old games
                    val matchToSnapshotDistance = Duration.between(matchPlayedAt, rankSnapshot.snapshotAt).abs()
                    if (matchToSnapshotDistance > MAX_MATCH_TO_SNAPSHOT_SKEW) {
                        excludedParticipantsOutsideSnapshotWindow++
                        continue
                    }
                    participantsWithRankSnapshot++

                    val dedupeKey = matchId to puuid
                    if (!seenMatchPuuid.add(dedupeKey)) {
                        deduplicatedParticipantEntries++
                        continue
                    }

                    val needsTimelineFallback = (
                        participant.challenges?.laneMinionsFirst10Minutes == null ||
                            participant.challenges.jungleCsBefore10Minutes == null
                        ) && "timeline:$normalizedRegion:$matchId" in timelineKeySet

                    if (needsTimelineFallback && !lazyTimelineLoaded) {
                        lazyTimelineLoaded = true
                        val tKey = "timeline:$normalizedRegion:$matchId"
                        lazyTimeline = redisCacheService.get(tKey, MatchTimelineDto::class.java)
                            ?: redisCacheService.multiGet(listOf(tKey), MatchTimelineDto::class.java)[tKey]
                        lazyFrameAt10m = findFrameAt10Minutes(lazyTimeline)
                    }

                    val participantFrame10m = if (lazyFrameAt10m != null) {
                        findParticipantFrame(lazyFrameAt10m, participant, lazyTimeline)
                    } else {
                        null
                    }

                    // Strictly lane-only RAW CS at 10m (primary metric, never percentages, never includes jungle camps)
                    val laneCs10 = participant.challenges?.laneMinionsFirst10Minutes?.toDouble()
                        ?: participantFrame10m?.minionsKilled?.toDouble()

                    // Strictly lane-only CS/min at end of game (totalMinionsKilled is lane minions only in Riot Match-v5)
                    val laneOnlyCsPerMin = participant.totalMinionsKilled?.let {
                        if (durationMinutes > 0.0) it.toDouble() / durationMinutes else null
                    }

                    // Separate pro-compatible total CS metrics: missing jungle counter MUST stay null (never default to 0)
                    val totalCsPerMinWithCamps = if (
                        participant.totalMinionsKilled != null &&
                        participant.neutralMinionsKilled != null &&
                        durationMinutes > 0.0
                    ) {
                        (participant.totalMinionsKilled + participant.neutralMinionsKilled).toDouble() / durationMinutes
                    } else {
                        null
                    }

                    val timelineTotalCs10WithCamps = if (
                        participantFrame10m?.minionsKilled != null &&
                        participantFrame10m.jungleMinionsKilled != null
                    ) {
                        (participantFrame10m.minionsKilled + participantFrame10m.jungleMinionsKilled).toDouble()
                    } else if (
                        participant.challenges?.laneMinionsFirst10Minutes != null &&
                        participant.challenges.jungleCsBefore10Minutes != null
                    ) {
                        participant.challenges.laneMinionsFirst10Minutes.toDouble() +
                            participant.challenges.jungleCsBefore10Minutes.toDouble()
                    } else {
                        null
                    }

                    val goldPerMin = participant.challenges?.goldPerMinute?.toDouble()
                        ?: participant.goldEarned?.let { if (durationMinutes > 0.0) it.toDouble() / durationMinutes else null }

                    val damagePerMin = participant.challenges?.damagePerMinute?.toDouble()
                        ?: participant.totalDamageDealtToChampions?.let {
                            if (durationMinutes > 0.0) it.toDouble() / durationMinutes else null
                        }

                    val visionScorePerMin = participant.challenges?.visionScorePerMinute?.toDouble()
                        ?: participant.visionScore?.let {
                            if (durationMinutes > 0.0) it.toDouble() / durationMinutes else null
                        }

                    val kp = participant.challenges?.killParticipation?.toDouble() ?: run {
                        val teamKills = teamKillsByTeamId[participant.teamId ?: 0] ?: 0
                        if (teamKills > 0 && participant.kills != null && participant.assists != null) {
                            ((participant.kills + participant.assists).toDouble() / teamKills.toDouble()).coerceIn(0.0, 1.0)
                        } else {
                            null
                        }
                    }

                    val deathsPerGame = participant.deaths?.toDouble()
                    val timeSpentDeadShare = participant.totalTimeSpentDead?.let { deadSec ->
                        if (durationSeconds > 0L) (deadSec.toDouble() / durationSeconds.toDouble()).coerceIn(0.0, 1.0) else null
                    }

                    if (candidateSamples.size < MAX_IN_MEMORY_PARTICIPANT_SAMPLES) {
                        candidateSamples.add(
                            ParticipantSample(
                                matchId = matchId,
                                puuid = puuid,
                                tier = rankSnapshot.tier,
                                role = role,
                                gameCreation = gameCreation,
                                rankSnapshotAt = rankSnapshot.snapshotAt,
                                laneCsAt10 = laneCs10,
                                laneOnlyCsPerMin = laneOnlyCsPerMin,
                                totalCsPerMinWithCamps = totalCsPerMinWithCamps,
                                timelineTotalCsAt10WithCamps = timelineTotalCs10WithCamps,
                                goldPerMin = goldPerMin,
                                damagePerMin = damagePerMin,
                                visionScorePerMin = visionScorePerMin,
                                killParticipation = kp,
                                deathsPerGame = deathsPerGame,
                                timeSpentDeadShare = timeSpentDeadShare
                            )
                        )
                    }
                }
            }
        }

        val latestCachedPatch = soloQueueMatchesByPatch.keys.maxWithOrNull(patchComparator)
            ?: matchesByPatchCounts.keys.maxWithOrNull(patchComparator)
        val groundedStorePatch = resolveGroundedCurrentPatch(
            region = normalizedRegion,
            observedCandidatePatch = latestCachedPatch,
            allowLightRedisMatchProbe = false
        )
        if (cleanTargetPatch != null && groundedStorePatch != null && cleanTargetPatch != groundedStorePatch) {
            return buildEmptyGuardedReport(
                region = normalizedRegion,
                now = scannedAt,
                reportSource = STOP_REASON_NON_CURRENT_PATCH_REFUSED,
                note = "Refused non-current patch '$cleanTargetPatch' for region '$normalizedRegion': grounded current patch is '$groundedStorePatch' (source=$GROUNDED_PATCH_SOURCE_LABEL)."
            )
        }
        val resolvedPatch = cleanTargetPatch ?: groundedStorePatch ?: latestCachedPatch
        val patchSelectionSource = when {
            cleanTargetPatch != null -> "EXPLICIT_TARGET_PATCH"
            latestCachedPatch != null -> "LATEST_CACHED_PATCH_IN_REDIS"
            groundedStorePatch != null -> GROUNDED_PATCH_SOURCE_LABEL
            else -> "NO_CACHED_PATCH_FOUND"
        }

        // 3. Group by (tier, role), merge with durable Postgres cell states, enforce per-player game cap (newest games first), and compute P25/Median/P75/IQR
        val groupedByCell = candidateSamples.groupBy { it.tier to it.role }
        var totalExcludedOverPlayerCap = 0
        var totalEligibleSamples = 0
        var totalDistinctEligiblePlayers = 0
        val distinctEligiblePlayersInScan = mutableSetOf<String>()
        val computedCells = mutableListOf<CohortBenchmarkCellDto>()
        val effectivePatchLabel = resolvedPatch ?: "UNKNOWN"

        val existingDurableStatesByCell = if (resolvedPatch != null && effectiveCap == CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER) {
            loadDurableCellSampleStatesForPatch(normalizedRegion, resolvedPatch)
        } else {
            emptyMap()
        }
        val existingLegacyCellsByKey = if (resolvedPatch != null && effectiveCap == CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER) {
            runCatching {
                cohortBenchmarkCellRepository.findByRegionAndPatchAndQueueIdOrderByTierAscRoleAsc(
                    region = normalizedRegion,
                    patch = resolvedPatch,
                    queueId = SOLO_QUEUE_ID
                ).mapNotNull { entityToDto(it) }
                    .associateBy { it.tier.uppercase() to it.role.uppercase() }
            }.getOrNull().orEmpty()
        } else {
            emptyMap()
        }

        val allCellKeys = (groupedByCell.keys + existingDurableStatesByCell.keys + existingLegacyCellsByKey.keys)
            .distinct()
            .sortedWith(
                compareBy<Pair<String, String>> { tierIndex(it.first) }.thenBy { roleIndex(it.second) }
            )
        val cellsToWriteToDb = mutableListOf<CohortBenchmarkCellDto>()

        for (cellKey in allCellKeys) {
            val (tier, role) = cellKey
            val cellCandidates = groupedByCell[cellKey].orEmpty()

            if (resolvedPatch != null && effectiveCap == CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER) {
                val existingState = existingDurableStatesByCell[cellKey]
                val legacyCell = existingLegacyCellsByKey[cellKey]
                if (existingState == null && cellCandidates.isEmpty() && legacyCell != null) {
                    totalExcludedOverPlayerCap += legacyCell.excludedOverPlayerCapGames
                    totalEligibleSamples += legacyCell.eligibleGames
                    totalDistinctEligiblePlayers += legacyCell.distinctPlayers
                    computedCells.add(legacyCell)
                    continue
                }
                val baseState = existingState ?: DurableCellSampleStateDto(
                    region = normalizedRegion,
                    patch = resolvedPatch,
                    queueId = SOLO_QUEUE_ID,
                    tier = tier,
                    role = role,
                    maxGamesPerPlayerCap = effectiveCap,
                    updatedAtEpochMilli = scannedAt.toEpochMilli()
                )
                val mergedState = if (cellCandidates.isNotEmpty()) {
                    val updated = foldParticipantSamplesIntoDurableState(
                        state = baseState,
                        samples = cellCandidates,
                        effectiveCap = effectiveCap,
                        nowEpochMilli = scannedAt.toEpochMilli()
                    )
                    if (updated != baseState || existingState == null) {
                        saveDurableCellSampleState(updated)
                    }
                    updated
                } else {
                    baseState
                }
                val durableCellDto = buildCellDtoFromDurableState(
                    state = mergedState,
                    patchSelectionSource = patchSelectionSource,
                    computedAt = scannedAt
                )
                val chosenCell = if (legacyCell != null && legacyCell.eligibleGames > durableCellDto.eligibleGames) {
                    legacyCell
                } else {
                    if (mergedState != baseState || legacyCell == null || durableCellDto.eligibleGames > legacyCell.eligibleGames) {
                        cellsToWriteToDb.add(durableCellDto)
                    }
                    durableCellDto
                }
                totalExcludedOverPlayerCap += chosenCell.excludedOverPlayerCapGames
                totalEligibleSamples += chosenCell.eligibleGames
                totalDistinctEligiblePlayers += chosenCell.distinctPlayers
                computedCells.add(chosenCell)
            } else {
                val byPlayer = cellCandidates.groupBy { it.puuid }
                val retainedSamples = mutableListOf<ParticipantSample>()
                var cellExcludedOverCap = 0

                for ((_, playerSamples) in byPlayer) {
                    val sortedNewestFirst = playerSamples.sortedWith(
                        compareByDescending<ParticipantSample> { it.gameCreation }.thenByDescending { it.matchId }
                    )
                    val kept = sortedNewestFirst.take(effectiveCap)
                    val dropped = (sortedNewestFirst.size - kept.size).coerceAtLeast(0)
                    cellExcludedOverCap += dropped
                    retainedSamples.addAll(kept)
                }

                totalExcludedOverPlayerCap += cellExcludedOverCap
                totalEligibleSamples += retainedSamples.size
                retainedSamples.forEach { distinctEligiblePlayersInScan.add(it.puuid) }

                val distinctPlayersCount = byPlayer.keys.size
                val eligibleGamesCount = retainedSamples.size
                val passesGate = distinctPlayersCount >= CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE &&
                    eligibleGamesCount >= CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE

                val gateStatus = if (passesGate) {
                    "READY_FOR_COLOR_BANDS"
                } else {
                    "INSUFFICIENT_SAMPLE (players=$distinctPlayersCount/${CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE}, games=$eligibleGamesCount/${CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE})"
                }

                val earliestSnapshot = retainedSamples.minOfOrNull { it.rankSnapshotAt }
                val latestSnapshot = retainedSamples.maxOfOrNull { it.rankSnapshotAt }
                val roleLaneCeiling = theoreticalLaneMinionSupplyAt10(resolvedPatch, role)

                val metricsBundle = buildMetricsBundleFromSamples(
                    samples = retainedSamples,
                    roleLaneCeiling = roleLaneCeiling
                )

                computedCells.add(
                    CohortBenchmarkCellDto(
                        region = normalizedRegion,
                        patch = effectivePatchLabel,
                        patchSelectionSource = patchSelectionSource,
                        queueId = SOLO_QUEUE_ID,
                        tier = tier,
                        role = role,
                        distinctPlayers = distinctPlayersCount,
                        eligibleGames = eligibleGamesCount,
                        maxGamesPerPlayerCap = effectiveCap,
                        excludedOverPlayerCapGames = cellExcludedOverCap,
                        passesQualityGate = passesGate,
                        colorBandsEnabled = passesGate,
                        qualityGateStatus = gateStatus,
                        earliestRankSnapshotAt = earliestSnapshot,
                        latestRankSnapshotAt = latestSnapshot,
                        computedAt = scannedAt,
                        metrics = metricsBundle
                    )
                )
            }
        }

        // 4. Persist compact de-identified cells to PostgreSQL/JPA and Redis only when using canonical game cap
        if (resolvedPatch != null &&
            computedCells.isNotEmpty() &&
            effectiveCap == CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER
        ) {
            persistDeidentifiedCells(
                region = normalizedRegion,
                patch = resolvedPatch,
                cellsToSaveInDb = cellsToWriteToDb,
                allCellsForCache = computedCells
            )
        }

        val finalDistinctPlayers = if (distinctEligiblePlayersInScan.isNotEmpty()) {
            maxOf(distinctEligiblePlayersInScan.size, totalDistinctEligiblePlayers)
        } else {
            totalDistinctEligiblePlayers
        }

        val inventory = CohortCacheInventoryDto(
            region = normalizedRegion,
            scannedAt = scannedAt,
            scanKeyCapPerNamespace = MAX_SCAN_KEYS_PER_NAMESPACE,
            maxRankSnapshotAgeHours = MAX_RANK_SNAPSHOT_AGE.toHours(),
            maxMatchAgeHours = MAX_MATCH_AGE.toHours(),
            maxMatchToSnapshotSkewHours = MAX_MATCH_TO_SNAPSHOT_SKEW.toHours(),
            cachedProfileCount = profileKeys.size,
            profilesWithSoloQueueRankSnapshot = profilesWithSoloQueueRank,
            excludedStaleRankSnapshots = excludedStaleRankSnapshots,
            cachedChallengerLeaderboardPlayers = challengerLeaderboardPlayers,
            totalDistinctRankedPlayersInCache = rankSnapshotsByPuuid.size,
            ranksByTier = ranksByTier,
            cachedMatchCount = cachedMatchCount,
            cachedTimelineCount = timelineKeys.size,
            matchesByPatch = matchesByPatchCounts.toSortedMap(patchComparator.reversed()),
            latestCachedPatch = latestCachedPatch ?: resolvedPatch,
            selectedTargetPatch = resolvedPatch,
            patchSelectionSource = patchSelectionSource,
            soloQueue420MatchesOnTargetPatch = soloQueue420MatchesOnTargetPatch,
            excludedNonSoloQueueMatches = excludedNonSoloQueueMatches,
            excludedMissingGameVersionMatches = excludedMissingGameVersionMatches,
            excludedOtherPatchMatches = excludedOtherPatchMatches,
            excludedShortOrRemakeMatches = excludedShortOrRemakeMatches,
            excludedStaleOrUnboundedMatches = excludedStaleOrUnboundedMatches,
            topMidBotParticipantCandidates = topMidBotParticipantCandidates,
            excludedOtherRoleParticipants = excludedOtherRoleParticipants,
            participantsWithRankSnapshot = participantsWithRankSnapshot,
            participantsWithoutRankSnapshot = participantsWithoutRankSnapshot,
            excludedParticipantsOutsideSnapshotWindow = excludedParticipantsOutsideSnapshotWindow,
            deduplicatedParticipantEntries = deduplicatedParticipantEntries,
            excludedOverPlayerCapSamples = totalExcludedOverPlayerCap,
            eligibleCohortSamples = totalEligibleSamples,
            distinctEligibleCohortPlayers = finalDistinctPlayers,
            cellsTotal = computedCells.size,
            cellsPassingQualityGate = computedCells.count { it.passesQualityGate }
        )

        val rateLimitVerification = riotApiRateLimiter.getVerificationSnapshot(
            region = normalizedRegion,
            networkCollectionEnabled = networkCollectionEnabled
        )
        val memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false)

        val midCeilingForPatch = theoreticalLaneMinionSupplyAt10(resolvedPatch, "MIDDLE")
        val methodologyNotes = listOf(
            "Bounded streaming cache-only extraction scans at most $MAX_SCAN_KEYS_PER_NAMESPACE Redis keys per namespace in small chunks (profiles=$PROFILE_SCAN_CHUNK_SIZE, snapshots=$SNAPSHOT_SCAN_CHUNK_SIZE, matches=$MATCH_SCAN_CHUNK_SIZE) for region '$normalizedRegion' with zero Riot API requests and zero full-list DTO accumulation, and folds samples into durable Postgres cell state (`cohort_cell_sample_states` + `cohort_benchmark_cells`).",
            "Only Ranked Solo (queueId=420) matches on grounded current patch '${resolvedPatch ?: "NONE"}' (source=$patchSelectionSource, latestCachedPatch=${latestCachedPatch ?: "NONE"}) with duration >= 600s and roles TOP, MIDDLE, BOTTOM are included; non-current patches (older or ahead of Data Dragon / live Ranked Solo source) are refused.",
            "Rank assignment strictly requires a fresh timestamped current-rank snapshot (age <= ${MAX_RANK_SNAPSHOT_AGE.toHours()}h) and recent match timestamp within ${MAX_MATCH_TO_SNAPSHOT_SKEW.toHours()}h of the snapshot (match age <= ${MAX_MATCH_AGE.toHours()}h); historical rank is never invented or projected onto distant games.",
            "Samples are deduplicated by match ID (`matchIdHash`) and capped at maxGamesPerPlayer=$effectiveCap newest games per player (`playerHash`) and maxPlayersPerCell=$MAX_PLAYERS_PER_DURABLE_CELL_STATE (5x the 50-player quality gate, <= 2,500 games/cell) in durable Postgres storage, batched per productive batch or per $DURABLE_CELL_FLUSH_PLAYER_INTERVAL players, independent of Redis eviction.",
            "RAW lane CS@10 (laneCsAt10, unit='lane_cs') is the primary CS@10 metric — never percentages and never hardcoded guesses (e.g. 95/100/105). Bands (P25/median/P75) are derived strictly from sufficient actual (tier, role) data.",
            "Per-role lane-only CS@10 theoretical supply ceiling (TOP=114, BOTTOM=114, MIDDLE=$midCeilingForPatch for patch ${resolvedPatch ?: "default"}) is kept strictly separate from pro-compatible total CS reference metrics (timelineTotalCsAt10WithCamps, totalCsPerMinWithCamps where includesJungleCamps=true and missing jungle counters stay null).",
            "Quality gate requires >= ${CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE} distinct players AND >= ${CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE} games per cell before passesQualityGate / colorBandsEnabled becomes true."
        )

        return CohortExtractionReportDto(
            reportSource = "FRESH_BOUNDED_EXTRACTION",
            inventory = inventory,
            rateLimitVerification = rateLimitVerification,
            memoryHeadroom = memoryHeadroom,
            cells = computedCells,
            methodologyNotes = methodologyNotes
        )
    }

    /**
     * Retrieves persisted de-identified cohort benchmark cells for [region] and optional [patch]
     * from the durable Postgres store (`cohort_benchmark_cells` / `cohort_cell_sample_states`).
     * Refuses non-current [patch] when a grounded current patch is established for [region].
     */
    fun getPersistedCohortCells(region: String, patch: String? = null): List<CohortBenchmarkCellDto> =
        getPersistedCohortCellsInternal(region = region, patch = patch, holdsRegionGate = false)

    private fun getPersistedCohortCellsInternal(
        region: String,
        patch: String? = null,
        holdsRegionGate: Boolean = false
    ): List<CohortBenchmarkCellDto> {
        val normalizedRegion = region.lowercase().trim()
        val cleanPatch = patch?.trim()?.takeIf { it.isNotBlank() }
        if (cleanPatch != null && !PATCH_REGEX.matches(cleanPatch)) {
            return emptyList()
        }
        val groundedPatch = resolveGroundedCurrentPatch(normalizedRegion, allowLightRedisMatchProbe = false)
        if (cleanPatch != null && groundedPatch != null && cleanPatch != groundedPatch) {
            return emptyList()
        }
        val effectivePatch = cleanPatch ?: groundedPatch
        if (!effectivePatch.isNullOrBlank()) {
            val cacheKey = benchmarkCacheKey(normalizedRegion, effectivePatch)
            val cached = runCatching {
                redisCacheService.get(cacheKey, Array<CohortBenchmarkCellDto>::class.java)
            }.getOrNull()
            if (cached != null && cached.isNotEmpty()) {
                return cached.toList()
            }
            val acquiredGateForRepair = if (holdsRegionGate) {
                true
            } else if (isCollectorProcessLockHeld(normalizedRegion)) {
                false
            } else {
                tryAcquireRegionWriteGate(normalizedRegion)
            }
            if (!acquiredGateForRepair) {
                // Another writer holds the per-region gate or collector lock; serve persisted benchmark cells
                // read-only without mutating inMemoryDurableCellStates or DB tables (no self-contention or false empty report).
                return cohortBenchmarkCellRepository.findByRegionAndPatchAndQueueIdOrderByTierAscRoleAsc(
                    region = normalizedRegion,
                    patch = effectivePatch,
                    queueId = SOLO_QUEUE_ID
                ).mapNotNull { entityToDto(it) }
            }
            try {
                val entities = cohortBenchmarkCellRepository.findByRegionAndPatchAndQueueIdOrderByTierAscRoleAsc(
                    region = normalizedRegion,
                    patch = effectivePatch,
                    queueId = SOLO_QUEUE_ID
                )
                val fromBenchmarkTableByKey = entities.mapNotNull { entityToDto(it) }
                    .associateBy { it.tier.uppercase() to it.role.uppercase() }
                val durableStates = loadDurableCellSampleStatesForPatch(normalizedRegion, effectivePatch)
                if (fromBenchmarkTableByKey.isEmpty() && durableStates.isEmpty()) {
                    return emptyList()
                }
                val now = Instant.ofEpochMilli(timeProvider.now())
                val allKeys = (fromBenchmarkTableByKey.keys + durableStates.keys)
                    .distinct()
                    .sortedWith(compareBy<Pair<String, String>> { tierIndex(it.first) }.thenBy { roleIndex(it.second) })
                val mergedCells = mutableListOf<CohortBenchmarkCellDto>()
                val missingFromBenchmarkTable = mutableListOf<CohortBenchmarkCellDto>()
                for (k in allKeys) {
                    val legacy = fromBenchmarkTableByKey[k]
                    val st = durableStates[k]
                    if (st != null && st.samplesByPlayerHash.isNotEmpty()) {
                        val rebuilt = buildCellDtoFromDurableState(
                            state = st,
                            patchSelectionSource = GROUNDED_PATCH_SOURCE_LABEL,
                            computedAt = now
                        )
                        if (legacy == null || rebuilt.eligibleGames >= legacy.eligibleGames) {
                            mergedCells.add(rebuilt)
                            if (legacy == null || rebuilt.eligibleGames > legacy.eligibleGames) {
                                missingFromBenchmarkTable.add(rebuilt)
                            }
                        } else {
                            mergedCells.add(legacy)
                        }
                    } else if (legacy != null) {
                        mergedCells.add(legacy)
                    }
                }
                if (missingFromBenchmarkTable.isNotEmpty()) {
                    persistDeidentifiedCells(
                        region = normalizedRegion,
                        patch = effectivePatch,
                        cellsToSaveInDb = missingFromBenchmarkTable,
                        allCellsForCache = mergedCells
                    )
                } else if (mergedCells.isNotEmpty()) {
                    runCatching { redisCacheService.set(cacheKey, mergedCells, BENCHMARK_CACHE_TTL) }
                }
                return mergedCells
            } finally {
                if (!holdsRegionGate) {
                    releaseRegionWriteGate(normalizedRegion)
                }
            }
        }

        val allForRegion = cohortBenchmarkCellRepository.findByRegionOrderByPatchDescTierAscRoleAsc(normalizedRegion)
        if (allForRegion.isEmpty()) return emptyList()
        val latestPatch = allForRegion.map { it.patch }.maxWithOrNull(patchComparator) ?: allForRegion.first().patch
        return allForRegion
            .filter { it.patch == latestPatch }
            .sortedWith(compareBy<CohortBenchmarkCellEntity> { tierIndex(it.tier) }.thenBy { roleIndex(it.role) })
            .mapNotNull { entityToDto(it) }
    }

    /**
     * Guarded, low-priority network cohort collection step.
     *
     * Refuses to execute unless:
     * 1. `cohort.network-collection.enabled=true` is explicitly configured, AND
     * 2. Memory headroom is below `maxMemoryUtilizationRatio` (with `>= minFreeMemoryBytes` free), AND
     * 3. Actual Riot `X-App-Rate-Limit` and `X-Method-Rate-Limit` headers have been verified on [region]
     *    with sufficient headroom, no active `429 Retry-After` / `service` window, and no active `HIGH`-priority user requests.
     */
    suspend fun runGuardedLowPriorityCollectionStep(
        region: String = "euw1",
        candidatePuuids: List<String>,
        maxNewMatchesPerPlayer: Int = CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER
    ): Map<String, Any> {
        val normalizedRegion = region.lowercase().trim()
        val effectiveCap = maxNewMatchesPerPlayer.coerceIn(1, CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER)
        val verification = riotApiRateLimiter.getVerificationSnapshot(
            region = normalizedRegion,
            networkCollectionEnabled = networkCollectionEnabled
        )

        if (!networkCollectionEnabled) {
            return mapOf(
                "executed" to false,
                "reason" to "NETWORK_COLLECTION_DISABLED_BY_CONFIG",
                "region" to normalizedRegion,
                "fetchedMatches" to 0
            )
        }

        val memSnap = getMemoryHeadroomSnapshot()
        if (!memSnap.hasHeadroomForLowPriority) {
            return mapOf(
                "executed" to false,
                "reason" to "PAUSED_MEMORY_HEADROOM",
                "region" to normalizedRegion,
                "effectiveUtilizationRatio" to memSnap.effectiveUtilizationRatio,
                "estimatedFreeHeadroomBytes" to memSnap.estimatedFreeHeadroomBytes,
                "fetchedMatches" to 0
            )
        }

        if (!verification.readyForLowPriorityNetworkCollection) {
            return mapOf(
                "executed" to false,
                "reason" to "RATE_LIMIT_VERIFICATION_OR_HEADROOM_NOT_READY",
                "region" to normalizedRegion,
                "appLimitsVerifiedFromHeaders" to verification.appLimitsVerifiedFromHeaders,
                "appHasHeadroomForLowPriority" to verification.appHasHeadroomForLowPriority,
                "verifiedMethodEndpoints" to verification.verifiedMethodEndpoints,
                "serviceRateLimitActive" to verification.serviceRateLimitActive,
                "foregroundYieldActive" to verification.foregroundYieldActive,
                "activeUserRequests" to verification.activeUserRequests,
                "retryAfterUntil" to (verification.retryAfterUntil?.toString() ?: "NONE"),
                "fetchedMatches" to 0
            )
        }

        var fetchedMatches = 0
        val resolvedMatchesForParticipantIndexing = ArrayList<MatchDto>(
            com.pride.summoner_searcher_api.repository.MAX_MATCHES_FOR_PARTICIPANT_INDEXING
        )
        val seenMatchIdsForParticipantIndexing = HashSet<String>(
            com.pride.summoner_searcher_api.repository.MAX_MATCHES_FOR_PARTICIPANT_INDEXING * 2
        )
        for (puuid in candidatePuuids.distinct()) {
            if (!getMemoryHeadroomSnapshot().hasHeadroomForLowPriority) {
                logger.info("Low-priority cohort worker pausing on {}: memory headroom near cap", normalizedRegion)
                break
            }
            riotApiRateLimiter.awaitLowPriorityClearance(normalizedRegion)
            val nowVerify = riotApiRateLimiter.getVerificationSnapshot(normalizedRegion, networkCollectionEnabled)
            if (!nowVerify.readyForLowPriorityNetworkCollection) {
                logger.info("Low-priority cohort worker pausing on {}: verification/headroom not ready", normalizedRegion)
                break
            }

            val matchIds = riotApiService.getMatchIdsByPuuidLowPriority(
                puuid = puuid,
                region = normalizedRegion,
                queueId = SOLO_QUEUE_ID,
                count = effectiveCap,
                start = 0
            ).orEmpty()

            for (matchId in matchIds.take(effectiveCap)) {
                val matchKey = "match:$normalizedRegion:$matchId"
                val cachedMatch = redisCacheService.get(matchKey, MatchDto::class.java)
                if (cachedMatch != null) {
                    if (resolvedMatchesForParticipantIndexing.size < com.pride.summoner_searcher_api.repository.MAX_MATCHES_FOR_PARTICIPANT_INDEXING &&
                        seenMatchIdsForParticipantIndexing.add(matchId)
                    ) {
                        resolvedMatchesForParticipantIndexing.add(cachedMatch)
                    }
                    continue
                }
                if (!getMemoryHeadroomSnapshot().hasHeadroomForLowPriority) {
                    logger.info("Low-priority cohort worker pausing before match fetch on {}: memory headroom near cap", normalizedRegion)
                    break
                }
                riotApiRateLimiter.awaitLowPriorityClearance(normalizedRegion)
                val matchVerify = riotApiRateLimiter.getVerificationSnapshot(normalizedRegion, networkCollectionEnabled)
                if (!matchVerify.readyForLowPriorityNetworkCollection) {
                    logger.info("Low-priority cohort worker pausing before match fetch on {}", normalizedRegion)
                    break
                }
                val match = riotApiService.getMatchByIdLowPriority(matchId, normalizedRegion) ?: continue
                redisCacheService.set(matchKey, match, MATCH_CACHE_TTL)
                fetchedMatches++
                if (resolvedMatchesForParticipantIndexing.size < com.pride.summoner_searcher_api.repository.MAX_MATCHES_FOR_PARTICIPANT_INDEXING &&
                    seenMatchIdsForParticipantIndexing.add(matchId)
                ) {
                    resolvedMatchesForParticipantIndexing.add(match)
                }
            }
        }

        if (resolvedMatchesForParticipantIndexing.isNotEmpty()) {
            indexResolvedCollectorMatchesSafely(resolvedMatchesForParticipantIndexing, normalizedRegion)
            resolvedMatchesForParticipantIndexing.clear()
            seenMatchIdsForParticipantIndexing.clear()
        }

        return mapOf(
            "executed" to true,
            "reason" to "COMPLETED_LOW_PRIORITY_STEP",
            "region" to normalizedRegion,
            "fetchedMatches" to fetchedMatches
        )
    }

    /**
     * Resumable, checkpointed LOW-priority collector batch for EUW (or specified [region]),
     * targeting current-patch Ranked Solo (`420`), roles `TOP`/`MIDDLE`/`BOTTOM`, all 10 rank tiers,
     * capped at `10` games/player per `(tier, role)` cell, with quality gate `50` players + `200` games per cell.
     *
     * Strictly enforces:
     * - 512MB container memory headroom safety gate (`PAUSED_MEMORY_HEADROOM`) before bulk scans, before each player,
     *   and before each match fetch.
     * - Bounded streaming cache-only inventory & checkpoint initialization first.
     * - Network calls start ONLY when `cohort.network-collection.enabled=true` AND actual App + Method
     *   rate-limit headers and headroom are verified, with no active `429 Retry-After` / `service` backoff
     *   and no active/recent foreground user request (`foregroundYieldActive == false`).
     * - Persists resumable checkpoint state in Redis (`cohort:collector:checkpoint:{region}:{patch}`) after each player
     *   and immediately on any yield/backoff/headroom/memory pause.
     */
    suspend fun runResumableLowPriorityCollectorBatch(
        region: String = "euw1",
        targetPatch: String? = null,
        seedPuuids: List<String> = emptyList(),
        maxPlayersPerBatch: Int = 25,
        maxGamesPerPlayer: Int = CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER,
        maxSessionNetworkCalls: Int? = null,
        sessionBaselineNetworkCalls: Int = 0,
        sessionProductiveBatchesBeforeBatch: Int = 0,
        maxSessionProductiveBatches: Int = 0,
        shouldStop: () -> Boolean = { false }
    ): CohortCollectorCheckpointDto {
        val normalizedRegion = region.lowercase().trim()
        val effectiveCap = maxGamesPerPlayer.coerceIn(1, CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER)
        val effectiveBatchLimit = maxPlayersPerBatch.coerceIn(1, 200)
        val nowInstant = Instant.ofEpochMilli(timeProvider.now())
        val cleanRequestedPatch = targetPatch?.trim()?.takeIf { it.isNotBlank() }

        if (!tryAcquireRegionWriteGate(normalizedRegion)) {
            val existingWhenLocked = getCollectorCheckpoint(normalizedRegion, cleanRequestedPatch)
                ?: if (cleanRequestedPatch != null) getCollectorCheckpoint(normalizedRegion, null) else null
            return (existingWhenLocked ?: CohortCollectorCheckpointDto(
                region = normalizedRegion,
                targetPatch = cleanRequestedPatch,
                patchSelectionSource = if (cleanRequestedPatch != null) "EXPLICIT_TARGET_PATCH" else "LOCKED_BY_ACTIVE_WRITER",
                maxGamesPerPlayerCap = effectiveCap,
                cellProgress = buildAllTargetCellProgress(
                    getPersistedCohortCellsInternal(normalizedRegion, cleanRequestedPatch, holdsRegionGate = false)
                ),
                startedAt = nowInstant,
                updatedAt = nowInstant
            )).let { base ->
                base.copy(
                    sessionProductiveBatchesCompleted = sessionProductiveBatchesBeforeBatch,
                    maxSessionProductiveBatches = maxSessionProductiveBatches,
                    sessionNetworkCallsMade = (base.totalNetworkCallsMade - sessionBaselineNetworkCalls).coerceAtLeast(0),
                    maxSessionNetworkCalls = maxSessionNetworkCalls ?: 0,
                    lastStopReason = "LOCKED_BY_ACTIVE_WRITER",
                    updatedAt = Instant.ofEpochMilli(timeProvider.now())
                )
            }
        }

        try {
        if (seedPuuids.size > MAX_EXPLICIT_SEED_PUUIDS || seedPuuids.any { !isValidCandidatePuuid(it) }) {
            throw IllegalArgumentException(
                "Invalid seedPuuids (max $MAX_EXPLICIT_SEED_PUUIDS non-blank PUUIDs of length <= $MAX_CANDIDATE_PUUID_LENGTH without whitespace or commas)."
            )
        }
        val existingCheckpoint = getCollectorCheckpoint(normalizedRegion, cleanRequestedPatch)
            ?: if (cleanRequestedPatch != null) getCollectorCheckpoint(normalizedRegion, null) else null
        if (seedPuuids.isNotEmpty()) {
            val preScanStalePatchAdvance = isCheckpointStalePatchAdvance(
                region = normalizedRegion,
                existingCheckpoint = existingCheckpoint,
                requestedPatch = cleanRequestedPatch
            )
            if (wouldExceedPendingQueueCap(existingCheckpoint, seedPuuids, preScanStalePatchAdvance)) {
                throw IllegalArgumentException(
                    "Explicit seedPuuid list would exceed pending queue cap ($MAX_CHECKPOINT_PENDING_PUUIDS); refusing before mutation."
                )
            }
        }

        // Pre-scan memory safety check: if memory is near the 512MB cap, yield BEFORE scanning Redis or making network calls!
        val preScanMem = getMemoryHeadroomSnapshot()
        if (!preScanMem.hasHeadroomForLowPriority) {
            val pausedCheckpoint = (existingCheckpoint ?: CohortCollectorCheckpointDto(
                region = normalizedRegion,
                targetPatch = cleanRequestedPatch,
                patchSelectionSource = if (cleanRequestedPatch != null) "EXPLICIT_TARGET_PATCH" else "DEFERRED_MEMORY_HEADROOM",
                maxGamesPerPlayerCap = effectiveCap,
                cellProgress = buildAllTargetCellProgress(emptyList()),
                startedAt = nowInstant,
                updatedAt = nowInstant
            )).let { base ->
                base.copy(
                    pausedForMemoryHeadroomCount = base.pausedForMemoryHeadroomCount + 1,
                    sessionProductiveBatchesCompleted = sessionProductiveBatchesBeforeBatch,
                    maxSessionProductiveBatches = maxSessionProductiveBatches,
                    sessionNetworkCallsMade = (base.totalNetworkCallsMade - sessionBaselineNetworkCalls).coerceAtLeast(0),
                    maxSessionNetworkCalls = maxSessionNetworkCalls ?: 0,
                    lastStopReason = "PAUSED_MEMORY_HEADROOM",
                    updatedAt = Instant.ofEpochMilli(timeProvider.now())
                )
            }
            saveCollectorCheckpoint(pausedCheckpoint)
            return pausedCheckpoint
        }

        // 1. Resolve single grounded current patch and refuse non-current explicit targetPatch
        val initialGroundedPatch = resolveGroundedCurrentPatch(
            region = normalizedRegion,
            allowLightRedisMatchProbe = true
        )
        if (cleanRequestedPatch != null && initialGroundedPatch != null && cleanRequestedPatch != initialGroundedPatch) {
            val refusedCheckpoint = (existingCheckpoint ?: CohortCollectorCheckpointDto(
                region = normalizedRegion,
                targetPatch = initialGroundedPatch,
                patchSelectionSource = GROUNDED_PATCH_SOURCE_LABEL,
                maxGamesPerPlayerCap = effectiveCap,
                cellProgress = buildAllTargetCellProgress(
                    getPersistedCohortCellsInternal(normalizedRegion, initialGroundedPatch, holdsRegionGate = true)
                ),
                startedAt = nowInstant,
                updatedAt = nowInstant
            )).let { base ->
                base.copy(
                    targetPatch = initialGroundedPatch,
                    patchSelectionSource = GROUNDED_PATCH_SOURCE_LABEL,
                    sessionProductiveBatchesCompleted = sessionProductiveBatchesBeforeBatch,
                    maxSessionProductiveBatches = maxSessionProductiveBatches,
                    sessionNetworkCallsMade = (base.totalNetworkCallsMade - sessionBaselineNetworkCalls).coerceAtLeast(0),
                    maxSessionNetworkCalls = maxSessionNetworkCalls ?: 0,
                    lastStopReason = STOP_REASON_NON_CURRENT_PATCH_REFUSED,
                    updatedAt = Instant.ofEpochMilli(timeProvider.now())
                )
            }
            saveCollectorCheckpoint(refusedCheckpoint)
            return refusedCheckpoint
        }

        // If an existing checkpoint was pinned to an older patch (e.g., 16.21) while the grounded current patch is newer (e.g., 16.22),
        // advance the collector to the grounded current patch and reset per-patch player game counts so collector and persisted cells never diverge.
        val checkpointStalePatchAdvance = existingCheckpoint?.targetPatch != null &&
            initialGroundedPatch != null &&
            patchComparator.compare(initialGroundedPatch, existingCheckpoint.targetPatch) > 0
        if (seedPuuids.isNotEmpty() && wouldExceedPendingQueueCap(existingCheckpoint, seedPuuids, checkpointStalePatchAdvance)) {
            throw IllegalArgumentException(
                "Explicit seedPuuid list would exceed pending queue cap ($MAX_CHECKPOINT_PENDING_PUUIDS); refusing before mutation."
            )
        }

        var effectivePatch = when {
            cleanRequestedPatch != null -> cleanRequestedPatch
            initialGroundedPatch != null -> initialGroundedPatch
            else -> existingCheckpoint?.targetPatch
        }
        val persistedCells = getPersistedCohortCellsInternal(normalizedRegion, effectivePatch, holdsRegionGate = true)
        if (effectivePatch == null && persistedCells.isNotEmpty()) {
            effectivePatch = persistedCells.first().patch
        }
        if (effectivePatch != null) {
            inMemoryGroundedPatchByRegion[normalizedRegion] = effectivePatch!!
        }
        var patchSource = when {
            cleanRequestedPatch != null -> "EXPLICIT_TARGET_PATCH"
            initialGroundedPatch != null -> GROUNDED_PATCH_SOURCE_LABEL
            existingCheckpoint?.patchSelectionSource != null -> existingCheckpoint.patchSelectionSource
            persistedCells.isNotEmpty() -> persistedCells.first().patchSelectionSource
            else -> "NO_CACHED_PATCH_FOUND"
        }

        val processedPuuids = if (checkpointStalePatchAdvance) {
            mutableSetOf()
        } else {
            existingCheckpoint?.processedPuuids?.take(MAX_CHECKPOINT_PROCESSED_PUUIDS)?.toMutableSet() ?: mutableSetOf()
        }
        val initialProcessedPuuidCount = processedPuuids.size
        val processedMatchIds = if (checkpointStalePatchAdvance) {
            mutableSetOf()
        } else {
            existingCheckpoint?.processedMatchIds?.take(MAX_CHECKPOINT_PROCESSED_MATCH_IDS)?.toMutableSet() ?: mutableSetOf()
        }
        val playerCellGameCounts = if (checkpointStalePatchAdvance) {
            mutableMapOf()
        } else {
            existingCheckpoint?.playerCellGameCounts?.toMutableMap() ?: mutableMapOf()
        }
        val pendingQueue = LinkedHashSet<String>()
        sanitizeSeedPuuids(seedPuuids).filter { it !in processedPuuids }.forEach {
            if (pendingQueue.size < MAX_CHECKPOINT_PENDING_PUUIDS) pendingQueue.add(it)
        }
        existingCheckpoint?.pendingCandidatePuuids?.filter { it !in processedPuuids }?.forEach {
            if (pendingQueue.size < MAX_CHECKPOINT_PENDING_PUUIDS) pendingQueue.add(it)
        }
        if (checkpointStalePatchAdvance) {
            existingCheckpoint?.processedPuuids?.forEach {
                if (pendingQueue.size < MAX_CHECKPOINT_PENDING_PUUIDS) pendingQueue.add(it)
            }
        }

        // Seed additional candidates from cache only when pendingQueue is completely empty
        if (pendingQueue.isEmpty() && getMemoryHeadroomSnapshot().hasHeadroomForLowPriority) {
            val discoveredFromCache = discoverCandidatePuuidsFromCache(normalizedRegion, effectivePatch)
            for (candidate in discoveredFromCache) {
                if (candidate !in processedPuuids && pendingQueue.size < MAX_CHECKPOINT_PENDING_PUUIDS) {
                    pendingQueue.add(candidate)
                }
            }
        }

        val persistedCellsByKey = persistedCells
            .associateBy { it.tier.uppercase() to it.role.uppercase() }
            .toMutableMap()
        val durableStatesByCell = if (effectivePatch != null) {
            loadDurableCellSampleStatesForPatch(normalizedRegion, effectivePatch!!).toMutableMap()
        } else {
            mutableMapOf()
        }

        fun rebuildCellProgressFromDurableStore(): Map<String, CohortCellProgressDto> {
            val result = LinkedHashMap<String, CohortCellProgressDto>()
            for (tier in TIER_ORDER) {
                for (role in listOf("TOP", "MIDDLE", "BOTTOM")) {
                    val pairKey = tier to role
                    val key = "$tier:$role"
                    val st = durableStatesByCell[pairKey]
                    val legacy = persistedCellsByKey[pairKey]
                    val durablePlayers = st?.samplesByPlayerHash?.count { (_, list) -> list.isNotEmpty() } ?: 0
                    val durableGames = st?.samplesByPlayerHash?.values?.sumOf { it.size.coerceAtMost(st.maxGamesPerPlayerCap) } ?: 0
                    val players = maxOf(durablePlayers, legacy?.distinctPlayers ?: 0)
                    val games = maxOf(durableGames, legacy?.eligibleGames ?: 0)
                    val passes = (legacy?.passesQualityGate == true) ||
                        (players >= CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE &&
                            games >= CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE)
                    result[key] = CohortCellProgressDto(
                        tier = tier,
                        role = role,
                        distinctPlayers = players,
                        eligibleGames = games,
                        targetPlayers = CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE,
                        targetGames = CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE,
                        passesQualityGate = passes,
                        deficitPlayers = (CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE - players).coerceAtLeast(0),
                        deficitGames = (CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE - games).coerceAtLeast(0)
                    )
                }
            }
            return mergeCellProgressWithPlayerCounts(result, playerCellGameCounts)
        }

        var cellProgress = rebuildCellProgressFromDurableStore()
        var cellsPassing = cellProgress.values.count { it.passesQualityGate }
        val startedAt = existingCheckpoint?.startedAt ?: nowInstant
        var totalNetworkCalls = existingCheckpoint?.totalNetworkCallsMade ?: 0
        var fetchedRankSnapshots = existingCheckpoint?.fetchedRankSnapshots ?: 0
        var fetchedMatchIdLists = existingCheckpoint?.fetchedMatchIdLists ?: 0
        var fetchedMatches = existingCheckpoint?.fetchedMatches ?: 0
        var yieldedToForeground = existingCheckpoint?.yieldedToForegroundCount ?: 0
        var pausedForRetryAfter = existingCheckpoint?.pausedForRetryAfterCount ?: 0
        var pausedForHeadroom = existingCheckpoint?.pausedForHeadroomCount ?: 0
        var pausedForMemoryHeadroom = existingCheckpoint?.pausedForMemoryHeadroomCount ?: 0

        fun currentSessionNetworkCalls(): Int = (totalNetworkCalls - sessionBaselineNetworkCalls).coerceAtLeast(0)

        fun currentSessionProductiveBatches(): Int {
            return if (processedPuuids.size > initialProcessedPuuidCount) {
                sessionProductiveBatchesBeforeBatch + 1
            } else {
                sessionProductiveBatchesBeforeBatch
            }
        }

        fun buildCurrentCheckpoint(stopReason: String): CohortCollectorCheckpointDto {
            return CohortCollectorCheckpointDto(
                region = normalizedRegion,
                targetPatch = effectivePatch,
                patchSelectionSource = patchSource,
                queueId = SOLO_QUEUE_ID,
                roles = listOf("TOP", "MIDDLE", "BOTTOM"),
                maxGamesPerPlayerCap = effectiveCap,
                targetPlayersPerCell = CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE,
                targetGamesPerCell = CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE,
                processedPuuids = processedPuuids.take(MAX_CHECKPOINT_PROCESSED_PUUIDS).toSet(),
                pendingCandidatePuuids = pendingQueue.filter { it !in processedPuuids }.take(MAX_CHECKPOINT_PENDING_PUUIDS),
                processedMatchIds = processedMatchIds.take(MAX_CHECKPOINT_PROCESSED_MATCH_IDS).toSet(),
                playerCellGameCounts = playerCellGameCounts.toMap(),
                cellProgress = cellProgress,
                cellsPassingQualityGate = cellsPassing,
                targetCellsCount = TIER_ORDER.size * ELIGIBLE_ROLES.size,
                totalNetworkCallsMade = totalNetworkCalls,
                fetchedRankSnapshots = fetchedRankSnapshots,
                fetchedMatchIdLists = fetchedMatchIdLists,
                fetchedMatches = fetchedMatches,
                yieldedToForegroundCount = yieldedToForeground,
                pausedForRetryAfterCount = pausedForRetryAfter,
                pausedForHeadroomCount = pausedForHeadroom,
                pausedForMemoryHeadroomCount = pausedForMemoryHeadroom,
                sessionProductiveBatchesCompleted = currentSessionProductiveBatches(),
                maxSessionProductiveBatches = maxSessionProductiveBatches,
                sessionNetworkCallsMade = currentSessionNetworkCalls(),
                maxSessionNetworkCalls = maxSessionNetworkCalls ?: 0,
                lastStopReason = stopReason,
                startedAt = startedAt,
                updatedAt = Instant.ofEpochMilli(timeProvider.now())
            )
        }

        if (shouldStop()) {
            val stoppedCheckpoint = buildCurrentCheckpoint("STOPPED_BY_OPERATOR")
            saveCollectorCheckpoint(stoppedCheckpoint)
            return stoppedCheckpoint
        }

        // 2. If all 30 target (tier, role) cells already pass 50 players + 200 games, stop with 0 network calls
        if (cellsPassing >= TIER_ORDER.size * ELIGIBLE_ROLES.size) {
            val doneCheckpoint = buildCurrentCheckpoint("ALL_TARGET_CELLS_SATISFIED")
            saveCollectorCheckpoint(doneCheckpoint)
            return doneCheckpoint
        }

        // 3. Enforce network-collection config gate
        if (!networkCollectionEnabled) {
            val disabledCheckpoint = buildCurrentCheckpoint("NETWORK_COLLECTION_DISABLED_BY_CONFIG")
            saveCollectorCheckpoint(disabledCheckpoint)
            return disabledCheckpoint
        }

        // 4. Enforce Session Network Call Cap + Memory Headroom + Actual App + Method + Service rate-limit header & headroom verification
        fun evaluateLivePauseReason(requiredEndpoint: String? = null): String? {
            if (shouldStop()) {
                return "STOPPED_BY_OPERATOR"
            }
            if (maxSessionNetworkCalls != null && currentSessionNetworkCalls() >= maxSessionNetworkCalls) {
                return "SESSION_NETWORK_CALL_CAP_REACHED"
            }
            val memSnap = getMemoryHeadroomSnapshot()
            if (!memSnap.hasHeadroomForLowPriority) {
                pausedForMemoryHeadroom++
                return "PAUSED_MEMORY_HEADROOM"
            }
            val reqSet = if (requiredEndpoint != null) setOf(requiredEndpoint) else emptySet()
            val snap = riotApiRateLimiter.getVerificationSnapshot(
                region = normalizedRegion,
                networkCollectionEnabled = networkCollectionEnabled,
                requiredEndpoints = reqSet
            )
            if (snap.foregroundYieldActive || snap.activeUserRequests > 0) {
                yieldedToForeground++
                return "PAUSED_FOREGROUND_USER_REQUEST"
            }
            if (snap.serviceRateLimitActive || snap.retryAfterUntil != null) {
                pausedForRetryAfter++
                return "PAUSED_RETRY_AFTER_BACKOFF"
            }
            if (!snap.appLimitsVerifiedFromHeaders || snap.verifiedMethodEndpoints.isEmpty()) {
                return "RATE_LIMIT_VERIFICATION_OR_HEADROOM_NOT_READY"
            }
            if (!snap.appHasHeadroomForLowPriority || snap.methodLimitsByEndpoint.values.any { !it.hasHeadroomForLowPriority }) {
                pausedForHeadroom++
                return "PAUSED_RATE_LIMIT_HEADROOM"
            }
            if (requiredEndpoint != null && requiredEndpoint in snap.missingRequiredMethodEndpoints) {
                return "RATE_LIMIT_VERIFICATION_OR_HEADROOM_NOT_READY"
            }
            return null
        }

        val initialPauseReason = evaluateLivePauseReason()
        if (initialPauseReason != null) {
            val pausedCheckpoint = buildCurrentCheckpoint(initialPauseReason)
            saveCollectorCheckpoint(pausedCheckpoint)
            return pausedCheckpoint
        }

        if (pendingQueue.isEmpty()) {
            val emptyCheckpoint = buildCurrentCheckpoint("NO_CANDIDATES_REMAINING")
            saveCollectorCheckpoint(emptyCheckpoint)
            return emptyCheckpoint
        }

        // 5. Process up to maxPlayersPerBatch candidates at LOW priority, batching Postgres cell & checkpoint writes
        //    per productive batch or per DURABLE_CELL_FLUSH_PLAYER_INTERVAL (10) players to avoid per-player write amplification.
        var playersProcessedThisBatch = 0
        var stopReason = "BATCH_BUDGET_REACHED_RESUMABLE"
        val minSnapshotInstant = Instant.ofEpochMilli(timeProvider.now()).minus(MAX_RANK_SNAPSHOT_AGE)
        val dirtyCellsInBatch = LinkedHashSet<Pair<String, String>>()

        fun flushDirtyCellsToPostgres() {
            val currentPatch = effectivePatch ?: return
            if (dirtyCellsInBatch.isEmpty()) return
            val nowPersist = Instant.ofEpochMilli(timeProvider.now())
            val cellsToSaveInDb = mutableListOf<CohortBenchmarkCellDto>()
            for (dirtyKey in dirtyCellsInBatch) {
                val st = durableStatesByCell[dirtyKey] ?: continue
                saveDurableCellSampleState(st)
                val cellDto = buildCellDtoFromDurableState(
                    state = st,
                    patchSelectionSource = patchSource,
                    computedAt = nowPersist
                )
                val existingLegacy = persistedCellsByKey[dirtyKey]
                if (existingLegacy == null || cellDto.eligibleGames >= existingLegacy.eligibleGames) {
                    persistedCellsByKey[dirtyKey] = cellDto
                    cellsToSaveInDb.add(cellDto)
                }
            }
            dirtyCellsInBatch.clear()
            if (cellsToSaveInDb.isNotEmpty() && effectiveCap == CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER) {
                val allSortedCells = persistedCellsByKey.values.sortedWith(
                    compareBy<CohortBenchmarkCellDto> { tierIndex(it.tier) }.thenBy { roleIndex(it.role) }
                )
                persistDeidentifiedCells(
                    region = normalizedRegion,
                    patch = currentPatch,
                    cellsToSaveInDb = cellsToSaveInDb,
                    allCellsForCache = allSortedCells
                )
            }
        }

        val resolvedMatchesForParticipantIndexing = ArrayList<MatchDto>(
            com.pride.summoner_searcher_api.repository.MAX_MATCHES_FOR_PARTICIPANT_INDEXING
        )
        val seenMatchIdsForParticipantIndexing = HashSet<String>(
            com.pride.summoner_searcher_api.repository.MAX_MATCHES_FOR_PARTICIPANT_INDEXING * 2
        )
        val candidatesThisBatch = pendingQueue.filter { it !in processedPuuids }.take(effectiveBatchLimit)
        outerLoop@ for (puuid in candidatesThisBatch) {
            val prePlayerPause = evaluateLivePauseReason()
            if (prePlayerPause != null) {
                stopReason = prePlayerPause
                break@outerLoop
            }

            // Step A: Resolve or fetch fresh Solo Queue rank snapshot
            var playerTier = getFreshCachedTierForPuuid(normalizedRegion, puuid, minSnapshotInstant)
            var playerSnapshotAt = Instant.ofEpochMilli(timeProvider.now())
            if (playerTier == null) {
                val rankPause = evaluateLivePauseReason("league-v4-entries-by-puuid")
                if (rankPause != null) {
                    stopReason = rankPause
                    break@outerLoop
                }
                val rankAttempts = java.util.concurrent.atomic.AtomicInteger(0)
                val rankFailure = java.util.concurrent.atomic.AtomicReference<String?>(null)
                val leagueEntry = try {
                    riotApiService.fetchLeagueRankLowPriority(
                        puuid = puuid,
                        region = normalizedRegion,
                        maxRetries = 0,
                        httpAttemptCounter = rankAttempts,
                        failureReasonHolder = rankFailure
                    )
                } catch (e: kotlinx.coroutines.CancellationException) {
                    throw e
                } catch (e: Exception) {
                    logger.warn(
                        "[CohortBenchmark] Exception during low-priority rank fetch for region={} puuid={}: {}",
                        normalizedRegion, puuid, e.message
                    )
                    stopReason = "SESSION_ERROR_ABORT"
                    break@outerLoop
                } finally {
                    totalNetworkCalls += rankAttempts.get().coerceAtLeast(1)
                }
                fetchedRankSnapshots++
                val postRankSnap = getLiveRateLimitVerification(normalizedRegion)
                if (rankFailure.get() == "HTTP_429_TOO_MANY_REQUESTS" || postRankSnap.serviceRateLimitActive || postRankSnap.retryAfterUntil != null) {
                    pausedForRetryAfter++
                    stopReason = "PAUSED_RETRY_AFTER_BACKOFF"
                    break@outerLoop
                }
                if (rankFailure.get() == "NETWORK_TIMEOUT") {
                    stopReason = "PAUSED_NETWORK_TIMEOUT"
                    break@outerLoop
                }
                val fetchedTier = leagueEntry?.tier?.uppercase()?.trim()?.takeIf { it in TIER_ORDER }
                if (fetchedTier != null && leagueEntry.queueType == "RANKED_SOLO_5x5") {
                    playerSnapshotAt = Instant.ofEpochMilli(timeProvider.now())
                    cacheRankSnapshot(
                        region = normalizedRegion,
                        puuid = puuid,
                        tier = fetchedTier,
                        rank = leagueEntry.rank,
                        leaguePoints = leagueEntry.leaguePoints,
                        snapshotAt = playerSnapshotAt
                    )
                    playerTier = fetchedTier
                } else {
                    // Unranked in Solo Queue; mark processed and batch checkpoint flush
                    if (processedPuuids.size < MAX_CHECKPOINT_PROCESSED_PUUIDS) processedPuuids.add(puuid)
                    pendingQueue.remove(puuid)
                    playersProcessedThisBatch++
                    if (playersProcessedThisBatch % DURABLE_CELL_FLUSH_PLAYER_INTERVAL == 0 &&
                        playersProcessedThisBatch < candidatesThisBatch.size
                    ) {
                        flushDirtyCellsToPostgres()
                        cellProgress = rebuildCellProgressFromDurableStore()
                        cellsPassing = cellProgress.values.count { it.passesQualityGate }
                        saveCollectorCheckpoint(buildCurrentCheckpoint("IN_PROGRESS"))
                    }
                    continue@outerLoop
                }
            }

            // Step B: Skip player if all 3 roles in their tier already pass quality gate (50 players + 200 games)
            // or if the player already reached the 10-game cap in every under-filled role of their tier
            val underfilledRolesForTier = ELIGIBLE_ROLES.filter { role ->
                val cell = cellProgress["$playerTier:$role"]
                val passes = cell?.passesQualityGate == true
                val playerGames = playerCellGameCounts["$playerTier:$role:$puuid"] ?: 0
                !passes && playerGames < effectiveCap
            }
            if (underfilledRolesForTier.isEmpty()) {
                if (processedPuuids.size < MAX_CHECKPOINT_PROCESSED_PUUIDS) processedPuuids.add(puuid)
                pendingQueue.remove(puuid)
                playersProcessedThisBatch++
                if (playersProcessedThisBatch % DURABLE_CELL_FLUSH_PLAYER_INTERVAL == 0 &&
                    playersProcessedThisBatch < candidatesThisBatch.size
                ) {
                    flushDirtyCellsToPostgres()
                    cellProgress = rebuildCellProgressFromDurableStore()
                    cellsPassing = cellProgress.values.count { it.passesQualityGate }
                    saveCollectorCheckpoint(buildCurrentCheckpoint("IN_PROGRESS"))
                }
                continue@outerLoop
            }

            // Step C: Fetch up to effectiveCap (10) recent Solo Queue match IDs at LOW priority
            val matchListPause = evaluateLivePauseReason("match-v5-ids-by-puuid")
            if (matchListPause != null) {
                stopReason = matchListPause
                break@outerLoop
            }
            val idsAttempts = java.util.concurrent.atomic.AtomicInteger(0)
            val idsFailure = java.util.concurrent.atomic.AtomicReference<String?>(null)
            val matchIds = try {
                riotApiService.getMatchIdsByPuuidLowPriority(
                    puuid = puuid,
                    region = normalizedRegion,
                    queueId = SOLO_QUEUE_ID,
                    count = effectiveCap,
                    start = 0,
                    maxRetries = 0,
                    httpAttemptCounter = idsAttempts,
                    failureReasonHolder = idsFailure
                ).orEmpty()
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.warn(
                    "[CohortBenchmark] Exception during low-priority match IDs fetch for region={} puuid={}: {}",
                    normalizedRegion, puuid, e.message
                )
                stopReason = "SESSION_ERROR_ABORT"
                break@outerLoop
            } finally {
                totalNetworkCalls += idsAttempts.get().coerceAtLeast(1)
            }
            fetchedMatchIdLists++
            val postIdsSnap = getLiveRateLimitVerification(normalizedRegion)
            if (idsFailure.get() == "HTTP_429_TOO_MANY_REQUESTS" || postIdsSnap.serviceRateLimitActive || postIdsSnap.retryAfterUntil != null) {
                pausedForRetryAfter++
                stopReason = "PAUSED_RETRY_AFTER_BACKOFF"
                break@outerLoop
            }
            if (idsFailure.get() == "NETWORK_TIMEOUT") {
                stopReason = "PAUSED_NETWORK_TIMEOUT"
                break@outerLoop
            }

            // Step D: Inspect/fetch matches on current patch, enforcing 10-game per-player cap and accumulating in batch state
            val ownMatchIdSet = matchIds.take(effectiveCap).toSet()
            val candidateMatchIds = if (ownMatchIdSet.size < effectiveCap && processedMatchIds.isNotEmpty()) {
                (ownMatchIdSet + processedMatchIds.filter { it !in ownMatchIdSet }.takeLast(effectiveCap)).take(effectiveCap)
            } else {
                ownMatchIdSet.toList()
            }
            matchLoop@ for (matchId in candidateMatchIds) {
                val isOwnListedMatch = matchId in ownMatchIdSet
                val allRolesCappedForPlayer = ELIGIBLE_ROLES.all { role ->
                    (playerCellGameCounts["$playerTier:$role:$puuid"] ?: 0) >= effectiveCap
                }
                if (allRolesCappedForPlayer) {
                    break@matchLoop
                }

                val matchKey = "match:$normalizedRegion:$matchId"
                var match = redisCacheService.get(matchKey, MatchDto::class.java)
                var freshlyFetchedFromRiot = false
                if (match == null) {
                    if (!isOwnListedMatch) {
                        continue@matchLoop
                    }
                    val matchFetchPause = evaluateLivePauseReason("match-v5-match-by-id")
                    if (matchFetchPause != null) {
                        stopReason = matchFetchPause
                        break@outerLoop
                    }
                    val matchAttempts = java.util.concurrent.atomic.AtomicInteger(0)
                    val matchFailure = java.util.concurrent.atomic.AtomicReference<String?>(null)
                    match = try {
                        riotApiService.getMatchByIdLowPriority(
                            matchId = matchId,
                            region = normalizedRegion,
                            maxRetries = 0,
                            httpAttemptCounter = matchAttempts,
                            failureReasonHolder = matchFailure
                        )
                    } catch (e: kotlinx.coroutines.CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        logger.warn(
                            "[CohortBenchmark] Exception during low-priority match detail fetch for region={} matchId={}: {}",
                            normalizedRegion, matchId, e.message
                        )
                        stopReason = "SESSION_ERROR_ABORT"
                        break@outerLoop
                    } finally {
                        totalNetworkCalls += matchAttempts.get().coerceAtLeast(1)
                    }
                    val postMatchSnap = getLiveRateLimitVerification(normalizedRegion)
                    if (matchFailure.get() == "HTTP_429_TOO_MANY_REQUESTS" || postMatchSnap.serviceRateLimitActive || postMatchSnap.retryAfterUntil != null) {
                        pausedForRetryAfter++
                        stopReason = "PAUSED_RETRY_AFTER_BACKOFF"
                        break@outerLoop
                    }
                    if (matchFailure.get() == "NETWORK_TIMEOUT") {
                        stopReason = "PAUSED_NETWORK_TIMEOUT"
                        break@outerLoop
                    }
                    if (match != null) {
                        redisCacheService.set(matchKey, match, MATCH_CACHE_TTL)
                        fetchedMatches++
                        freshlyFetchedFromRiot = true
                    }
                }
                if (isOwnListedMatch && processedMatchIds.size < MAX_CHECKPOINT_PROCESSED_MATCH_IDS) {
                    processedMatchIds.add(matchId)
                }
                val info = match?.info ?: continue@matchLoop
                if (!isOwnListedMatch && info.participants.none { it.puuid == puuid }) {
                    continue@matchLoop
                }
                if (resolvedMatchesForParticipantIndexing.size < com.pride.summoner_searcher_api.repository.MAX_MATCHES_FOR_PARTICIPANT_INDEXING &&
                    seenMatchIdsForParticipantIndexing.add(matchId)
                ) {
                    resolvedMatchesForParticipantIndexing.add(match)
                }
                val matchPatch = extractMajorMinorPatch(info.gameVersion)
                if (info.queueId == SOLO_QUEUE_ID && matchPatch != null) {
                    if (freshlyFetchedFromRiot) {
                        recordFreshRankedSoloMatchPatch(normalizedRegion, matchPatch)
                    }
                    val liveGrounded = resolveGroundedCurrentPatch(
                        region = normalizedRegion,
                        observedCandidatePatch = matchPatch,
                        allowLightRedisMatchProbe = false
                    ) ?: matchPatch
                    if (cleanRequestedPatch != null && liveGrounded != cleanRequestedPatch) {
                        // Explicit targetPatch is either older than or ahead of the grounded current patch -> refuse non-current patch!
                        effectivePatch = liveGrounded
                        patchSource = GROUNDED_PATCH_SOURCE_LABEL
                        stopReason = STOP_REASON_NON_CURRENT_PATCH_REFUSED
                        break@outerLoop
                    }
                    if (effectivePatch == null || (cleanRequestedPatch == null && patchComparator.compare(liveGrounded, effectivePatch!!) > 0)) {
                        // Advance auto-patch collector to the newly grounded current patch so collector and persisted cells never diverge (e.g. 16.21 -> 16.22)
                        effectivePatch = liveGrounded
                        patchSource = GROUNDED_PATCH_SOURCE_LABEL
                        dirtyCellsInBatch.clear()
                        durableStatesByCell.clear()
                        durableStatesByCell.putAll(loadDurableCellSampleStatesForPatch(normalizedRegion, liveGrounded))
                        persistedCellsByKey.clear()
                        getPersistedCohortCellsInternal(normalizedRegion, liveGrounded, holdsRegionGate = true).forEach {
                            persistedCellsByKey[it.tier.uppercase() to it.role.uppercase()] = it
                        }
                        playerCellGameCounts.clear()
                    }
                }
                // Match IDs are ordered newest-first; stop inspecting older matches once we cross into an older patch
                if (effectivePatch != null && matchPatch != null && patchComparator.compare(matchPatch, effectivePatch!!) < 0) {
                    if (isOwnListedMatch) break@matchLoop else continue@matchLoop
                }
                val durationSeconds = info.gameDuration ?: 0L
                val isRemakeOrEarlySurrender = durationSeconds < MIN_GAME_DURATION_SECONDS ||
                    info.participants.any { it.gameEndedInEarlySurrender == true || it.teamEarlySurrendered == true }
                if (info.queueId != SOLO_QUEUE_ID || isRemakeOrEarlySurrender) {
                    continue@matchLoop
                }
                if (effectivePatch != null && matchPatch != effectivePatch) {
                    continue@matchLoop
                }

                val durationMinutes = durationSeconds.toDouble() / 60.0
                val gameCreation = info.gameCreation ?: timeProvider.now()
                val teamKillsByTeamId = info.participants
                    .groupBy { it.teamId ?: 0 }
                    .mapValues { (_, plist) -> plist.sumOf { it.kills ?: 0 } }

                for (participant in info.participants) {
                    val role = resolveNormalizedRole(participant)
                    if (role !in ELIGIBLE_ROLES) continue
                    val pPuuid = participant.puuid?.takeIf { it.isNotBlank() } ?: continue
                    if (pPuuid !in processedPuuids && pendingQueue.size < MAX_CHECKPOINT_PENDING_PUUIDS) {
                        pendingQueue.add(pPuuid)
                    }
                    val participantTier = if (pPuuid == puuid) {
                        playerTier
                    } else {
                        getFreshCachedTierForPuuid(normalizedRegion, pPuuid, minSnapshotInstant)
                    } ?: continue

                    val cellKeyPair = participantTier to role
                    val currentPatchNonNull = effectivePatch ?: continue
                    val baseCellState = durableStatesByCell[cellKeyPair] ?: DurableCellSampleStateDto(
                        region = normalizedRegion,
                        patch = currentPatchNonNull,
                        queueId = SOLO_QUEUE_ID,
                        tier = participantTier,
                        role = role,
                        maxGamesPerPlayerCap = effectiveCap,
                        updatedAtEpochMilli = timeProvider.now()
                    )

                    val sample = extractParticipantSampleFromMatch(
                        matchId = matchId,
                        puuid = pPuuid,
                        tier = participantTier,
                        role = role,
                        gameCreation = gameCreation,
                        rankSnapshotAt = playerSnapshotAt,
                        participant = participant,
                        durationSeconds = durationSeconds,
                        durationMinutes = durationMinutes,
                        teamKillsByTeamId = teamKillsByTeamId
                    )
                    val updatedCellState = foldParticipantSamplesIntoDurableState(
                        state = baseCellState,
                        samples = listOf(sample),
                        effectiveCap = effectiveCap,
                        nowEpochMilli = timeProvider.now()
                    )
                    if (updatedCellState != baseCellState) {
                        durableStatesByCell[cellKeyPair] = updatedCellState
                        dirtyCellsInBatch.add(cellKeyPair)
                    }
                    val pHash = hashIdentifier("player:$normalizedRegion:$pPuuid")
                    val retainedForParticipant = updatedCellState.samplesByPlayerHash[pHash]?.size ?: 0
                    val countKey = "$participantTier:$role:$pPuuid"
                    if (retainedForParticipant > 0) {
                        playerCellGameCounts[countKey] = retainedForParticipant.coerceAtMost(effectiveCap)
                    }
                }
            }

            if (processedPuuids.size < MAX_CHECKPOINT_PROCESSED_PUUIDS) {
                processedPuuids.add(puuid)
            }
            pendingQueue.remove(puuid)
            playersProcessedThisBatch++
            cellProgress = rebuildCellProgressFromDurableStore()
            cellsPassing = cellProgress.values.count { it.passesQualityGate }

            if (playersProcessedThisBatch % DURABLE_CELL_FLUSH_PLAYER_INTERVAL == 0 &&
                playersProcessedThisBatch < candidatesThisBatch.size
            ) {
                flushDirtyCellsToPostgres()
                saveCollectorCheckpoint(buildCurrentCheckpoint("IN_PROGRESS"))
            }
        }

        if (resolvedMatchesForParticipantIndexing.isNotEmpty()) {
            indexResolvedCollectorMatchesSafely(resolvedMatchesForParticipantIndexing, normalizedRegion)
            resolvedMatchesForParticipantIndexing.clear()
            seenMatchIdsForParticipantIndexing.clear()
        }

        // 6. Flush batched dirty cell states & benchmark cells once at the end of the productive batch
        flushDirtyCellsToPostgres()
        if (playersProcessedThisBatch > 0 || fetchedMatches > (existingCheckpoint?.fetchedMatches ?: 0)) {
            cellProgress = rebuildCellProgressFromDurableStore()
            cellsPassing = cellProgress.values.count { it.passesQualityGate }
        }

        if (stopReason != "SESSION_ERROR_ABORT") {
            if (cellsPassing >= TIER_ORDER.size * ELIGIBLE_ROLES.size) {
                stopReason = "ALL_TARGET_CELLS_SATISFIED"
            } else if (maxSessionNetworkCalls != null && currentSessionNetworkCalls() >= maxSessionNetworkCalls &&
                (stopReason == "BATCH_BUDGET_REACHED_RESUMABLE" || stopReason == "SESSION_NETWORK_CALL_CAP_REACHED")
            ) {
                stopReason = "SESSION_NETWORK_CALL_CAP_REACHED"
            } else if (stopReason == "BATCH_BUDGET_REACHED_RESUMABLE" && pendingQueue.none { it !in processedPuuids }) {
                if (getMemoryHeadroomSnapshot(allowGcHintOnPressure = false).hasHeadroomForLowPriority) {
                    for (candidate in discoverCandidatePuuidsFromCache(normalizedRegion, effectivePatch)) {
                        if (candidate !in processedPuuids && pendingQueue.size < MAX_CHECKPOINT_PENDING_PUUIDS) {
                            pendingQueue.add(candidate)
                        }
                    }
                }
                if (pendingQueue.none { it !in processedPuuids }) {
                    stopReason = "NO_CANDIDATES_REMAINING"
                } else if (maxSessionProductiveBatches > 0 && currentSessionProductiveBatches() >= maxSessionProductiveBatches) {
                    stopReason = "SESSION_BATCH_CAP_REACHED"
                }
            } else if (stopReason == "BATCH_BUDGET_REACHED_RESUMABLE" && maxSessionProductiveBatches > 0 && currentSessionProductiveBatches() >= maxSessionProductiveBatches) {
                stopReason = "SESSION_BATCH_CAP_REACHED"
            }
        }

        val finalCheckpoint = buildCurrentCheckpoint(stopReason)
        saveCollectorCheckpoint(finalCheckpoint)
        return finalCheckpoint
        } finally {
            releaseRegionWriteGate(normalizedRegion)
        }
    }

    fun isValidRegion(region: String): Boolean = region.lowercase().trim() in ALLOWED_REGIONS

    fun isValidPatchOrNull(patch: String?): Boolean {
        val clean = patch?.trim()?.takeIf { it.isNotBlank() } ?: return true
        return PATCH_REGEX.matches(clean)
    }

    fun isValidCandidatePuuid(raw: String?): Boolean {
        val clean = raw?.trim() ?: return false
        return clean.isNotBlank() &&
            clean.length <= MAX_CANDIDATE_PUUID_LENGTH &&
            clean.none { it.isWhitespace() || it == ',' || it.isISOControl() }
    }

    fun sanitizeSeedPuuids(rawSeeds: List<String>): List<String> {
        return rawSeeds
            .asSequence()
            .map { it.trim() }
            .filter { isValidCandidatePuuid(it) }
            .distinct()
            .take(MAX_EXPLICIT_SEED_PUUIDS)
            .toList()
    }

    fun isCheckpointStalePatchAdvance(
        region: String,
        existingCheckpoint: CohortCollectorCheckpointDto?,
        requestedPatch: String? = null
    ): Boolean {
        val cpPatch = existingCheckpoint?.targetPatch ?: return false
        val cleanRequested = cleanPatchCandidate(requestedPatch)
        val grounded = resolveGroundedCurrentPatch(
            region = region.lowercase().trim(),
            allowLightRedisMatchProbe = false,
            allowExternalNetworkLookup = false
        ) ?: cleanRequested ?: return false
        if (cleanRequested != null && grounded != cleanRequested) {
            return false
        }
        return patchComparator.compare(grounded, cpPatch) > 0
    }

    fun wouldExceedPendingQueueCap(
        existingCheckpoint: CohortCollectorCheckpointDto?,
        seedPuuids: List<String>,
        checkpointStalePatchAdvance: Boolean = false
    ): Boolean {
        val cleanSeeds = sanitizeSeedPuuids(seedPuuids)
        if (cleanSeeds.isEmpty()) return false
        val processedSet = if (checkpointStalePatchAdvance) {
            emptySet()
        } else {
            existingCheckpoint?.processedPuuids?.take(MAX_CHECKPOINT_PROCESSED_PUUIDS)?.toSet().orEmpty()
        }
        val existingPending = LinkedHashSet<String>()
        existingCheckpoint?.pendingCandidatePuuids?.forEach { candidate ->
            if (candidate !in processedSet && existingPending.size < MAX_CHECKPOINT_PENDING_PUUIDS) {
                existingPending.add(candidate)
            }
        }
        if (checkpointStalePatchAdvance) {
            existingCheckpoint?.processedPuuids?.forEach { candidate ->
                if (candidate !in processedSet && existingPending.size < MAX_CHECKPOINT_PENDING_PUUIDS) {
                    existingPending.add(candidate)
                }
            }
        }
        val netNewSeedCount = cleanSeeds.count { it !in processedSet && it !in existingPending }
        return existingPending.size + netNewSeedCount > MAX_CHECKPOINT_PENDING_PUUIDS
    }

    fun getLiveRateLimitVerification(region: String): RateLimitVerificationSnapshotDto {
        val normalizedRegion = region.lowercase().trim()
        return riotApiRateLimiter.getVerificationSnapshot(
            region = normalizedRegion,
            networkCollectionEnabled = networkCollectionEnabled,
            requiredEndpoints = REQUIRED_COLLECTOR_ENDPOINTS
        )
    }

    fun acquireCollectorProcessLock(region: String): Boolean {
        val normalizedRegion = region.lowercase().trim()
        return redisCacheService.setIfAbsent("lock:cohort:collector:active:$normalizedRegion", "ACTIVE", COLLECTOR_LOCK_TTL)
    }

    fun isCollectorProcessLockHeld(region: String): Boolean {
        val normalizedRegion = region.lowercase().trim()
        val value = runCatching {
            redisCacheService.get("lock:cohort:collector:active:$normalizedRegion", String::class.java)
        }.getOrNull()
        return value != null && value.isNotBlank()
    }

    private fun isReportRecomputeGuardHeld(region: String, patch: String?): Boolean {
        val normalizedRegion = region.lowercase().trim()
        val value = runCatching {
            redisCacheService.get(recomputeGuardLockKey(normalizedRegion, patch), String::class.java)
        }.getOrNull()
        return value != null && value.isNotBlank()
    }

    fun refreshCollectorProcessLock(region: String) {
        val normalizedRegion = region.lowercase().trim()
        redisCacheService.set("lock:cohort:collector:active:$normalizedRegion", "ACTIVE", COLLECTOR_LOCK_TTL)
    }

    fun releaseCollectorProcessLock(region: String) {
        val normalizedRegion = region.lowercase().trim()
        redisCacheService.delete("lock:cohort:collector:active:$normalizedRegion")
    }

    private data class PendingSingleCellWrite(
        val mapKey: String,
        val tier: String,
        val role: String,
        val updatedState: DurableCellSampleStateDto,
        val stateJson: String,
        val distinctPlayersCount: Int,
        val eligibleGamesCount: Int,
        val passesGate: Boolean,
        val updatedAtInstant: Instant,
        val cellDto: CohortBenchmarkCellDto,
        val metricsJson: String,
        val netNewSamplesInCell: Int
    )

    /**
     * Bounded, cache-only cohort ingestion for a single cached player ([puuid]) and at most 10 exact cached match IDs.
     *
     * Strictly enforces:
     * - Zero Riot API network calls and zero Redis `SCAN` (`scanKeys`) calls.
     * - Extracts ONLY [puuid]'s own qualified Ranked Solo (`420`) samples (`TOP`, `MIDDLE`, `BOTTOM`) on the grounded current patch.
     * - Zero co-participant rank lookups and zero `cohort_collector_checkpoints` / `pendingQueue` / `processedPuuids` writes.
     * - Requires both [cohortCellSampleStateRepository] and a usable [org.springframework.transaction.support.TransactionTemplate]
     *   (with a non-null `transactionManager`) when persisting; fails closed with `0` writes if either is missing/unwired.
     * - Serializes against same-process report/collector/repair writers via [regionWriteGates] (same-process only; does not
     *   provide distributed multi-JVM transaction isolation) plus exact Redis lock keys (`lock:cohort:collector:active:{region}`
     *   and exact `lock:cohort:report:{region}:{patch|latest}`).
     * - Point-loads only the touched `(tier, role)` cell(s), refuses to overwrite divergent unsaved [inMemoryDurableCellStates]
     *   entries (`REFUSED_DIVERGENT_IN_MEMORY_CELL_STATE`), and commits both `cohort_cell_sample_states` and
     *   `cohort_benchmark_cells` inside a single atomic DB transaction.
     */
    fun ingestCachedPlayerByExactIds(
        region: String = "euw1",
        puuid: String,
        targetPatch: String? = null,
        explicitMatchIds: List<String> = emptyList(),
        maxGamesPerPlayer: Int = CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER
    ): CohortCachedPlayerIngestionResultDto {
        val normalizedRegion = region.lowercase().trim()
        val cleanPatch = targetPatch?.trim()?.takeIf { it.isNotBlank() }
        if (normalizedRegion !in ALLOWED_REGIONS) {
            return CohortCachedPlayerIngestionResultDto(
                region = normalizedRegion,
                targetPatch = cleanPatch,
                status = "INVALID_REGION",
                memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                notes = listOf("Unsupported region '$normalizedRegion'; zero Redis or DB operations executed.")
            )
        }
        val cleanPuuid = puuid.trim()
        if (cleanPuuid.isBlank() || cleanPuuid.any { it.isWhitespace() || it == ',' }) {
            return CohortCachedPlayerIngestionResultDto(
                region = normalizedRegion,
                targetPatch = cleanPatch,
                status = "INVALID_PUUID",
                memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                notes = listOf("Exactly one non-blank PUUID is required; zero Redis or DB operations executed.")
            )
        }
        if (cleanPatch != null && !PATCH_REGEX.matches(cleanPatch)) {
            return CohortCachedPlayerIngestionResultDto(
                region = normalizedRegion,
                targetPatch = cleanPatch,
                status = "INVALID_PATCH_FORMAT",
                memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                notes = listOf("Invalid patch format '$cleanPatch' (expected major.minor); zero Redis or DB operations executed.")
            )
        }

        val playerHash = hashIdentifier("player:$normalizedRegion:$cleanPuuid")
        val sampleRepo = cohortCellSampleStateRepository
        if (sampleRepo == null) {
            return CohortCachedPlayerIngestionResultDto(
                region = normalizedRegion,
                targetPatch = cleanPatch,
                status = "SAMPLE_STATE_REPOSITORY_UNWIRED",
                playerHash = playerHash,
                memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                notes = listOf("CohortCellSampleStateRepository is not wired; failing closed with zero writes.")
            )
        }
        val txTemplate = transactionTemplate
        if (txTemplate == null || txTemplate.transactionManager == null) {
            return CohortCachedPlayerIngestionResultDto(
                region = normalizedRegion,
                targetPatch = cleanPatch,
                status = "TRANSACTION_MANAGER_REQUIRED",
                playerHash = playerHash,
                memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                notes = listOf("Usable PlatformTransactionManager/TransactionTemplate is required for atomic two-table cohort ingestion; failing closed with zero writes.")
            )
        }

        val memSnap = getMemoryHeadroomSnapshot()
        if (!memSnap.hasHeadroomForLowPriority) {
            return CohortCachedPlayerIngestionResultDto(
                region = normalizedRegion,
                targetPatch = cleanPatch,
                status = "PAUSED_MEMORY_HEADROOM",
                playerHash = playerHash,
                memoryHeadroom = memSnap,
                notes = listOf("Memory headroom is above low-priority safety threshold; skipping cached ingestion with zero writes.")
            )
        }

        if (!tryAcquireRegionWriteGate(normalizedRegion)) {
            return CohortCachedPlayerIngestionResultDto(
                region = normalizedRegion,
                targetPatch = cleanPatch,
                status = "LOCKED_BY_ACTIVE_WRITER",
                playerHash = playerHash,
                memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                notes = listOf("Another cohort write is active in-process for region '$normalizedRegion'; zero writes performed.")
            )
        }

        try {
            if (isReportRecomputeGuardHeld(normalizedRegion, null) ||
                (cleanPatch != null && isReportRecomputeGuardHeld(normalizedRegion, cleanPatch))
            ) {
                return CohortCachedPlayerIngestionResultDto(
                    region = normalizedRegion,
                    targetPatch = cleanPatch,
                    status = "LOCKED_BY_ACTIVE_WRITER",
                    playerHash = playerHash,
                    memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                    notes = listOf("Report recompute lock is active in Redis for region '$normalizedRegion'; zero writes performed.")
                )
            }

            if (!acquireCollectorProcessLock(normalizedRegion)) {
                return CohortCachedPlayerIngestionResultDto(
                    region = normalizedRegion,
                    targetPatch = cleanPatch,
                    status = "LOCKED_BY_ACTIVE_WRITER",
                    playerHash = playerHash,
                    memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                    notes = listOf("Collector process lock is active in Redis for region '$normalizedRegion'; zero writes performed.")
                )
            }

            try {
                val groundedPatch = resolveGroundedCurrentPatch(
                    region = normalizedRegion,
                    allowLightRedisMatchProbe = false,
                    allowExternalNetworkLookup = false
                )
                if (groundedPatch == null) {
                    return CohortCachedPlayerIngestionResultDto(
                        region = normalizedRegion,
                        targetPatch = cleanPatch,
                        status = "GROUNDED_PATCH_UNAVAILABLE",
                        playerHash = playerHash,
                        memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                        notes = listOf("No grounded current patch available in cache or durable stores for region '$normalizedRegion' (network-free fail-closed resolver); zero writes performed.")
                    )
                }
                if (cleanPatch != null && cleanPatch != groundedPatch) {
                    return CohortCachedPlayerIngestionResultDto(
                        region = normalizedRegion,
                        targetPatch = groundedPatch,
                        status = STOP_REASON_NON_CURRENT_PATCH_REFUSED,
                        playerHash = playerHash,
                        memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                        notes = listOf("Refused non-current patch '$cleanPatch' for region '$normalizedRegion': grounded current patch is '$groundedPatch'.")
                    )
                }
                if (groundedPatch != cleanPatch && isReportRecomputeGuardHeld(normalizedRegion, groundedPatch)) {
                    return CohortCachedPlayerIngestionResultDto(
                        region = normalizedRegion,
                        targetPatch = groundedPatch,
                        status = "LOCKED_BY_ACTIVE_WRITER",
                        playerHash = playerHash,
                        memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                        notes = listOf("Report recompute lock is active in Redis for patch '$groundedPatch' in region '$normalizedRegion'; zero writes performed.")
                    )
                }

                val now = Instant.ofEpochMilli(timeProvider.now())
                val minSnapshotInstant = now.minus(MAX_RANK_SNAPSHOT_AGE)
                val maxFutureSkewInstant = now.plus(Duration.ofHours(2))
                val minMatchInstant = now.minus(MAX_MATCH_AGE)
                val effectiveCap = maxGamesPerPlayer.coerceIn(1, CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER)

                // 1. Point-lookup single player's fresh Solo Queue rank snapshot from exact keys (zero SCAN, zero Riot calls)
                val cachedProfile = redisCacheService.get("player:profile:$normalizedRegion:$cleanPuuid", SummonerProfileDto::class.java)
                val cachedRankSnap = redisCacheService.get("cohort:rank:snapshot:$normalizedRegion:$cleanPuuid", CohortRankSnapshotDto::class.java)

                var resolvedRankSnapshot: RankSnapshot? = null
                val profileRank = cachedProfile?.soloQueueRank
                val profileRefreshedAt = cachedProfile?.lastRefreshed
                val profileTier = profileRank?.tier?.uppercase()?.trim()?.takeIf { it in TIER_ORDER }
                if (profileTier != null &&
                    (profileRank.queueType == null || profileRank.queueType == "RANKED_SOLO_5x5") &&
                    profileRefreshedAt != null &&
                    !profileRefreshedAt.isBefore(minSnapshotInstant) &&
                    !profileRefreshedAt.isAfter(maxFutureSkewInstant)
                ) {
                    resolvedRankSnapshot = RankSnapshot(
                        puuid = cleanPuuid,
                        tier = profileTier,
                        snapshotAt = profileRefreshedAt
                    )
                }

                if (cachedRankSnap != null && cachedRankSnap.queueType == "RANKED_SOLO_5x5") {
                    val snapTier = cachedRankSnap.tier.uppercase().trim().takeIf { it in TIER_ORDER }
                    val snapAt = cachedRankSnap.snapshotAt
                    if (snapTier != null && !snapAt.isBefore(minSnapshotInstant) && !snapAt.isAfter(maxFutureSkewInstant)) {
                        if (resolvedRankSnapshot == null || snapAt.isAfter(resolvedRankSnapshot.snapshotAt)) {
                            resolvedRankSnapshot = RankSnapshot(
                                puuid = cleanPuuid,
                                tier = snapTier,
                                snapshotAt = snapAt
                            )
                        }
                    }
                }

                if (resolvedRankSnapshot == null) {
                    val lbKeys = listOf(
                        "leaderboard:$normalizedRegion::RANKED_SOLO_5x5",
                        "leaderboard:$normalizedRegion:RANKED_SOLO_5x5"
                    )
                    for (lbKey in lbKeys) {
                        val cachedLb = redisCacheService.get(lbKey, CachedLeaderboardDto::class.java) ?: continue
                        val lbRefreshed = cachedLb.lastRefreshed ?: continue
                        val queue = cachedLb.leaderboard?.queue
                        if (queue != null && queue != "RANKED_SOLO_5x5") continue
                        if (lbRefreshed.isBefore(minSnapshotInstant) || lbRefreshed.isAfter(maxFutureSkewInstant)) continue
                        val hasEntry = cachedLb.leaderboard?.entries?.any { it.puuid?.trim() == cleanPuuid } == true
                        if (hasEntry) {
                            val lbTier = cachedLb.leaderboard?.tier?.uppercase()?.trim()?.takeIf { it in TIER_ORDER } ?: "CHALLENGER"
                            resolvedRankSnapshot = RankSnapshot(
                                puuid = cleanPuuid,
                                tier = lbTier,
                                snapshotAt = lbRefreshed
                            )
                            break
                        }
                    }
                }

                if (resolvedRankSnapshot == null) {
                    return CohortCachedPlayerIngestionResultDto(
                        region = normalizedRegion,
                        targetPatch = groundedPatch,
                        status = "SKIPPED_UNRANKED_OR_STALE_RANK",
                        playerHash = playerHash,
                        memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                        notes = listOf("No fresh Ranked Solo (queueId=420) rank snapshot found in cache for player; zero writes performed.")
                    )
                }

                // 2. Select at most effectiveCap (<= 10) exact match IDs lazily via Sequence from explicitMatchIds or cached profile
                val cleanedExplicitIds = explicitMatchIds
                    .asSequence()
                    .map { it.trim() }
                    .filter { it.isNotBlank() }
                    .distinct()
                    .take(effectiveCap)
                    .toList()
                val candidateMatchIds = if (cleanedExplicitIds.isNotEmpty()) {
                    cleanedExplicitIds
                } else {
                    val fromAllIds = cachedProfile?.allMatchIds.orEmpty()
                        .asSequence()
                        .map { it.trim() }
                        .filter { it.isNotBlank() }
                        .distinct()
                        .take(effectiveCap)
                        .toList()
                    if (fromAllIds.isNotEmpty()) {
                        fromAllIds
                    } else {
                        cachedProfile?.recentMatches.orEmpty()
                            .asSequence()
                            .mapNotNull { it.metadata?.matchId?.trim()?.takeIf { id -> id.isNotBlank() } }
                            .distinct()
                            .take(effectiveCap)
                            .toList()
                    }
                }

                if (candidateMatchIds.isEmpty()) {
                    return CohortCachedPlayerIngestionResultDto(
                        region = normalizedRegion,
                        targetPatch = groundedPatch,
                        status = "NO_CACHED_MATCH_IDS",
                        playerHash = playerHash,
                        tier = resolvedRankSnapshot.tier,
                        memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                        notes = listOf("No explicit or profile-cached match IDs available for player; zero writes performed.")
                    )
                }

                val candidateMatchIdSet = candidateMatchIds.toSet()
                val profileRecentByMatchId = cachedProfile?.recentMatches.orEmpty()
                    .asSequence()
                    .mapNotNull { m ->
                        val id = m.metadata?.matchId?.trim()?.takeIf { it in candidateMatchIdSet }
                        if (id != null) id to m else null
                    }
                    .toMap()

                val resolvedPatch: String = groundedPatch
                var excludedWrongPatchMatches = 0
                var excludedStaleOrSkewMatches = 0
                var excludedNonSoloOrRemakeMatches = 0
                var excludedIneligibleRoleMatches = 0
                var missingOrUncachedMatches = 0
                val seenMatchIds = HashSet<String>()
                val extractedSamples = mutableListOf<ParticipantSample>()

                for (matchId in candidateMatchIds) {
                    if (!seenMatchIds.add(matchId)) continue
                    val match = redisCacheService.get("match:$normalizedRegion:$matchId", MatchDto::class.java)
                        ?: profileRecentByMatchId[matchId]
                    val info = match?.info
                    if (info == null) {
                        missingOrUncachedMatches++
                        continue
                    }

                    val durationSeconds = info.gameDuration ?: 0L
                    val isRemakeOrEarlySurrender = durationSeconds < MIN_GAME_DURATION_SECONDS ||
                        info.participants.any { it.gameEndedInEarlySurrender == true || it.teamEarlySurrendered == true }
                    if (info.queueId != SOLO_QUEUE_ID || isRemakeOrEarlySurrender) {
                        excludedNonSoloOrRemakeMatches++
                        continue
                    }

                    val matchPatch = extractMajorMinorPatch(info.gameVersion)
                    if (matchPatch == null || matchPatch != resolvedPatch) {
                        excludedWrongPatchMatches++
                        continue
                    }

                    val gameCreation = info.gameCreation ?: 0L
                    if (gameCreation <= 0L) {
                        excludedStaleOrSkewMatches++
                        continue
                    }
                    val matchPlayedAt = Instant.ofEpochMilli(gameCreation)
                    if (matchPlayedAt.isBefore(minMatchInstant) || matchPlayedAt.isAfter(maxFutureSkewInstant)) {
                        excludedStaleOrSkewMatches++
                        continue
                    }
                    val matchToSnapshotDistance = Duration.between(matchPlayedAt, resolvedRankSnapshot.snapshotAt).abs()
                    if (matchToSnapshotDistance > MAX_MATCH_TO_SNAPSHOT_SKEW) {
                        excludedStaleOrSkewMatches++
                        continue
                    }

                    val ownParticipant = info.participants.find { it.puuid?.trim() == cleanPuuid }
                    if (ownParticipant == null) {
                        missingOrUncachedMatches++
                        continue
                    }
                    val role = resolveNormalizedRole(ownParticipant)
                    if (role !in ELIGIBLE_ROLES) {
                        excludedIneligibleRoleMatches++
                        continue
                    }

                    val durationMinutes = durationSeconds.toDouble() / 60.0
                    val teamKillsByTeamId = info.participants
                        .groupBy { it.teamId ?: 0 }
                        .mapValues { (_, plist) -> plist.sumOf { it.kills ?: 0 } }

                    extractedSamples.add(
                        extractParticipantSampleFromMatch(
                            matchId = matchId,
                            puuid = cleanPuuid,
                            tier = resolvedRankSnapshot.tier,
                            role = role,
                            gameCreation = gameCreation,
                            rankSnapshotAt = resolvedRankSnapshot.snapshotAt,
                            participant = ownParticipant,
                            durationSeconds = durationSeconds,
                            durationMinutes = durationMinutes,
                            teamKillsByTeamId = teamKillsByTeamId
                        )
                    )
                }

                if (extractedSamples.isEmpty()) {
                    return CohortCachedPlayerIngestionResultDto(
                        region = normalizedRegion,
                        targetPatch = resolvedPatch,
                        status = "NO_ELIGIBLE_SAMPLES",
                        playerHash = playerHash,
                        tier = resolvedRankSnapshot.tier,
                        inspectedMatchIdsCount = candidateMatchIds.size,
                        qualifiedSamplesExtracted = 0,
                        netNewSamplesPersisted = 0,
                        excludedWrongPatchMatches = excludedWrongPatchMatches,
                        excludedStaleOrSkewMatches = excludedStaleOrSkewMatches,
                        excludedNonSoloOrRemakeMatches = excludedNonSoloOrRemakeMatches,
                        excludedIneligibleRoleMatches = excludedIneligibleRoleMatches,
                        missingOrUncachedMatches = missingOrUncachedMatches,
                        memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                        notes = listOf("No eligible current-patch Ranked Solo TOP/MIDDLE/BOTTOM samples found in inspected cached matches; zero writes performed.")
                    )
                }

                // 3. Point-load only the touched (tier, role) cells, refuse divergent unsaved in-memory state, and fold samples
                val samplesByCell = extractedSamples.groupBy { it.tier.uppercase().trim() to it.role.uppercase().trim() }
                val pendingWrites = mutableListOf<PendingSingleCellWrite>()
                val nowEpochMilli = now.toEpochMilli()

                for ((cellKey, cellSamples) in samplesByCell) {
                    val (cellTier, cellRole) = cellKey
                    val mapKey = durableCellMapKey(normalizedRegion, resolvedPatch, cellTier, cellRole)

                    val existingSampleEntity = try {
                        sampleRepo.findByRegionAndPatchAndQueueIdAndTierAndRole(
                            region = normalizedRegion,
                            patch = resolvedPatch,
                            queueId = SOLO_QUEUE_ID,
                            tier = cellTier,
                            role = cellRole
                        )
                    } catch (e: Exception) {
                        logger.warn("Failed to point-load durable cell sample state for {} {} {} {}: {}", normalizedRegion, resolvedPatch, cellTier, cellRole, e.message)
                        return CohortCachedPlayerIngestionResultDto(
                            region = normalizedRegion,
                            targetPatch = resolvedPatch,
                            status = "PERSISTENCE_ERROR",
                            playerHash = playerHash,
                            tier = resolvedRankSnapshot.tier,
                            inspectedMatchIdsCount = candidateMatchIds.size,
                            qualifiedSamplesExtracted = extractedSamples.size,
                            netNewSamplesPersisted = 0,
                            excludedWrongPatchMatches = excludedWrongPatchMatches,
                            excludedStaleOrSkewMatches = excludedStaleOrSkewMatches,
                            excludedNonSoloOrRemakeMatches = excludedNonSoloOrRemakeMatches,
                            excludedIneligibleRoleMatches = excludedIneligibleRoleMatches,
                            missingOrUncachedMatches = missingOrUncachedMatches,
                            memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                            notes = listOf("Failed to read existing durable cell sample state for $cellTier:$cellRole; zero writes performed.")
                        )
                    }

                    val dbState: DurableCellSampleStateDto? = if (existingSampleEntity != null) {
                        try {
                            objectMapper.readValue(existingSampleEntity.samplesJson, DurableCellSampleStateDto::class.java)
                        } catch (e: Exception) {
                            logger.warn("Corrupt durable cell sample state JSON for {} {} {} {}: {}", normalizedRegion, resolvedPatch, cellTier, cellRole, e.message)
                            return CohortCachedPlayerIngestionResultDto(
                                region = normalizedRegion,
                                targetPatch = resolvedPatch,
                                status = "PERSISTENCE_ERROR",
                                playerHash = playerHash,
                                tier = resolvedRankSnapshot.tier,
                                inspectedMatchIdsCount = candidateMatchIds.size,
                                qualifiedSamplesExtracted = extractedSamples.size,
                                netNewSamplesPersisted = 0,
                                excludedWrongPatchMatches = excludedWrongPatchMatches,
                                excludedStaleOrSkewMatches = excludedStaleOrSkewMatches,
                                excludedNonSoloOrRemakeMatches = excludedNonSoloOrRemakeMatches,
                                excludedIneligibleRoleMatches = excludedIneligibleRoleMatches,
                                missingOrUncachedMatches = missingOrUncachedMatches,
                                memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                                notes = listOf("Corrupt durable cell sample state JSON for $cellTier:$cellRole; failing closed with zero writes.")
                            )
                        }
                    } else {
                        null
                    }

                    val inMemState = inMemoryDurableCellStates[mapKey]
                    if (inMemState != null && (dbState == null || inMemState != dbState)) {
                        return CohortCachedPlayerIngestionResultDto(
                            region = normalizedRegion,
                            targetPatch = resolvedPatch,
                            status = "REFUSED_DIVERGENT_IN_MEMORY_CELL_STATE",
                            playerHash = playerHash,
                            tier = resolvedRankSnapshot.tier,
                            inspectedMatchIdsCount = candidateMatchIds.size,
                            qualifiedSamplesExtracted = extractedSamples.size,
                            netNewSamplesPersisted = 0,
                            excludedWrongPatchMatches = excludedWrongPatchMatches,
                            excludedStaleOrSkewMatches = excludedStaleOrSkewMatches,
                            excludedNonSoloOrRemakeMatches = excludedNonSoloOrRemakeMatches,
                            excludedIneligibleRoleMatches = excludedIneligibleRoleMatches,
                            missingOrUncachedMatches = missingOrUncachedMatches,
                            memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                            notes = listOf("Refused to overwrite divergent unsaved in-memory durable cell state for $cellTier:$cellRole; zero DB or Redis writes performed.")
                        )
                    }

                    val baseState = dbState ?: DurableCellSampleStateDto(
                        region = normalizedRegion,
                        patch = resolvedPatch,
                        queueId = SOLO_QUEUE_ID,
                        tier = cellTier,
                        role = cellRole,
                        maxGamesPerPlayerCap = effectiveCap,
                        updatedAtEpochMilli = nowEpochMilli
                    )
                    val beforePlayerMatches = baseState.samplesByPlayerHash[playerHash]?.map { it.matchIdHash }?.toSet().orEmpty()
                    val updatedState = foldParticipantSamplesIntoDurableState(
                        state = baseState,
                        samples = cellSamples,
                        effectiveCap = effectiveCap,
                        nowEpochMilli = nowEpochMilli
                    )
                    if (updatedState == baseState) {
                        continue
                    }
                    val afterPlayerMatches = updatedState.samplesByPlayerHash[playerHash]?.map { it.matchIdHash }?.toSet().orEmpty()
                    val netNewInCell = (afterPlayerMatches - beforePlayerMatches).size
                    val cellDto = buildCellDtoFromDurableState(
                        state = updatedState,
                        patchSelectionSource = if (cleanPatch != null) "EXPLICIT_TARGET_PATCH" else GROUNDED_PATCH_SOURCE_LABEL,
                        computedAt = now
                    )
                    val stateJson = objectMapper.writeValueAsString(updatedState)
                    val metricsJson = objectMapper.writeValueAsString(cellDto.metrics)
                    pendingWrites.add(
                        PendingSingleCellWrite(
                            mapKey = mapKey,
                            tier = cellTier,
                            role = cellRole,
                            updatedState = updatedState,
                            stateJson = stateJson,
                            distinctPlayersCount = cellDto.distinctPlayers,
                            eligibleGamesCount = cellDto.eligibleGames,
                            passesGate = cellDto.passesQualityGate,
                            updatedAtInstant = now,
                            cellDto = cellDto,
                            metricsJson = metricsJson,
                            netNewSamplesInCell = netNewInCell
                        )
                    )
                }

                if (pendingWrites.isEmpty()) {
                    return CohortCachedPlayerIngestionResultDto(
                        region = normalizedRegion,
                        targetPatch = resolvedPatch,
                        status = "NO_NEW_ELIGIBLE_SAMPLES",
                        playerHash = playerHash,
                        tier = resolvedRankSnapshot.tier,
                        inspectedMatchIdsCount = candidateMatchIds.size,
                        qualifiedSamplesExtracted = extractedSamples.size,
                        netNewSamplesPersisted = 0,
                        excludedWrongPatchMatches = excludedWrongPatchMatches,
                        excludedStaleOrSkewMatches = excludedStaleOrSkewMatches,
                        excludedNonSoloOrRemakeMatches = excludedNonSoloOrRemakeMatches,
                        excludedIneligibleRoleMatches = excludedIneligibleRoleMatches,
                        missingOrUncachedMatches = missingOrUncachedMatches,
                        memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                        notes = listOf("All qualified samples for player were already recorded or capped in durable cell storage; zero DB writes performed.")
                    )
                }

                // 4. Persist both cohort_cell_sample_states and cohort_benchmark_cells inside a single atomic DB transaction
                try {
                    txTemplate.executeWithoutResult {
                        for (plan in pendingWrites) {
                            val existingSample = sampleRepo.findByRegionAndPatchAndQueueIdAndTierAndRole(
                                region = normalizedRegion,
                                patch = resolvedPatch,
                                queueId = SOLO_QUEUE_ID,
                                tier = plan.tier,
                                role = plan.role
                            )
                            if (existingSample != null) {
                                existingSample.distinctPlayers = plan.distinctPlayersCount
                                existingSample.eligibleGames = plan.eligibleGamesCount
                                existingSample.excludedOverPlayerCapGames = plan.updatedState.excludedOverPlayerCapGames
                                existingSample.passesQualityGate = plan.passesGate
                                existingSample.samplesJson = plan.stateJson
                                existingSample.updatedAt = plan.updatedAtInstant
                                sampleRepo.save(existingSample)
                            } else {
                                sampleRepo.save(
                                    CohortCellSampleStateEntity(
                                        region = normalizedRegion,
                                        patch = resolvedPatch,
                                        queueId = SOLO_QUEUE_ID,
                                        tier = plan.tier,
                                        role = plan.role,
                                        distinctPlayers = plan.distinctPlayersCount,
                                        eligibleGames = plan.eligibleGamesCount,
                                        excludedOverPlayerCapGames = plan.updatedState.excludedOverPlayerCapGames,
                                        passesQualityGate = plan.passesGate,
                                        samplesJson = plan.stateJson,
                                        updatedAt = plan.updatedAtInstant
                                    )
                                )
                            }

                            val existingBench = cohortBenchmarkCellRepository.findByRegionAndPatchAndQueueIdAndTierAndRole(
                                region = normalizedRegion,
                                patch = resolvedPatch,
                                queueId = SOLO_QUEUE_ID,
                                tier = plan.tier,
                                role = plan.role
                            )
                            if (existingBench != null) {
                                existingBench.distinctPlayers = plan.cellDto.distinctPlayers
                                existingBench.eligibleGames = plan.cellDto.eligibleGames
                                existingBench.maxGamesPerPlayerCap = plan.cellDto.maxGamesPerPlayerCap
                                existingBench.excludedOverPlayerCapGames = plan.cellDto.excludedOverPlayerCapGames
                                existingBench.passesQualityGate = plan.cellDto.passesQualityGate
                                existingBench.colorBandsEnabled = plan.cellDto.colorBandsEnabled
                                existingBench.earliestRankSnapshotAt = plan.cellDto.earliestRankSnapshotAt
                                existingBench.latestRankSnapshotAt = plan.cellDto.latestRankSnapshotAt
                                existingBench.computedAt = plan.cellDto.computedAt
                                existingBench.metricsJson = plan.metricsJson
                                cohortBenchmarkCellRepository.save(existingBench)
                            } else {
                                cohortBenchmarkCellRepository.save(
                                    CohortBenchmarkCellEntity(
                                        region = normalizedRegion,
                                        patch = resolvedPatch,
                                        queueId = SOLO_QUEUE_ID,
                                        tier = plan.tier,
                                        role = plan.role,
                                        distinctPlayers = plan.cellDto.distinctPlayers,
                                        eligibleGames = plan.cellDto.eligibleGames,
                                        maxGamesPerPlayerCap = plan.cellDto.maxGamesPerPlayerCap,
                                        excludedOverPlayerCapGames = plan.cellDto.excludedOverPlayerCapGames,
                                        passesQualityGate = plan.cellDto.passesQualityGate,
                                        colorBandsEnabled = plan.cellDto.colorBandsEnabled,
                                        earliestRankSnapshotAt = plan.cellDto.earliestRankSnapshotAt,
                                        latestRankSnapshotAt = plan.cellDto.latestRankSnapshotAt,
                                        computedAt = plan.cellDto.computedAt,
                                        metricsJson = plan.metricsJson
                                    )
                                )
                            }
                        }
                    }
                } catch (e: Exception) {
                    logger.warn("Atomic DB transaction failed during exact cached player ingestion for {} {}: {}", normalizedRegion, resolvedPatch, e.message)
                    return CohortCachedPlayerIngestionResultDto(
                        region = normalizedRegion,
                        targetPatch = resolvedPatch,
                        status = "PERSISTENCE_ERROR",
                        playerHash = playerHash,
                        tier = resolvedRankSnapshot.tier,
                        inspectedMatchIdsCount = candidateMatchIds.size,
                        qualifiedSamplesExtracted = extractedSamples.size,
                        netNewSamplesPersisted = 0,
                        excludedWrongPatchMatches = excludedWrongPatchMatches,
                        excludedStaleOrSkewMatches = excludedStaleOrSkewMatches,
                        excludedNonSoloOrRemakeMatches = excludedNonSoloOrRemakeMatches,
                        excludedIneligibleRoleMatches = excludedIneligibleRoleMatches,
                        missingOrUncachedMatches = missingOrUncachedMatches,
                        memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                        notes = listOf("Atomic database transaction rolled back on persistence error; zero cell state or benchmark changes committed.")
                    )
                }

                // 5. Post-commit synchronization: update in-memory map ONLY if key already existed, increment counters, and refresh/evict Redis caches
                for (plan in pendingWrites) {
                    durableSampleStateDbWriteCount.incrementAndGet()
                    benchmarkCellDbWriteCount.incrementAndGet()
                    if (inMemoryDurableCellStates.containsKey(plan.mapKey)) {
                        inMemoryDurableCellStates[plan.mapKey] = plan.updatedState
                    }
                }
                inMemoryGroundedPatchByRegion[normalizedRegion] = resolvedPatch

                val postCommitCacheWarnings = mutableListOf<String>()
                runCatching {
                    val allPersistedCells = cohortBenchmarkCellRepository.findByRegionAndPatchAndQueueIdOrderByTierAscRoleAsc(
                        region = normalizedRegion,
                        patch = resolvedPatch,
                        queueId = SOLO_QUEUE_ID
                    ).mapNotNull { entityToDto(it) }
                    if (allPersistedCells.isNotEmpty()) {
                        redisCacheService.set(benchmarkCacheKey(normalizedRegion, resolvedPatch), allPersistedCells, BENCHMARK_CACHE_TTL)
                    } else {
                        redisCacheService.delete(benchmarkCacheKey(normalizedRegion, resolvedPatch))
                    }
                }.onFailure { err ->
                    postCommitCacheWarnings.add("Failed to refresh benchmark Redis cache (${err.javaClass.simpleName})")
                    runCatching {
                        redisCacheService.delete(benchmarkCacheKey(normalizedRegion, resolvedPatch))
                    }.onFailure { delErr ->
                        postCommitCacheWarnings.add("Failed fallback eviction of benchmark Redis cache (${delErr.javaClass.simpleName})")
                    }
                }
                runCatching {
                    redisCacheService.delete(reportCacheKey(normalizedRegion, resolvedPatch))
                }.onFailure { err ->
                    postCommitCacheWarnings.add("Failed to evict patch report Redis cache (${err.javaClass.simpleName})")
                }
                runCatching {
                    redisCacheService.delete(reportCacheKey(normalizedRegion, null))
                }.onFailure { err ->
                    postCommitCacheWarnings.add("Failed to evict latest report Redis cache (${err.javaClass.simpleName})")
                }

                val totalNetNew = pendingWrites.sumOf { it.netNewSamplesInCell }
                val updatedCellDtos = pendingWrites.map { it.cellDto }
                val finalStatus = if (postCommitCacheWarnings.isEmpty()) {
                    "COMPLETED"
                } else {
                    "COMMITTED_WITH_CACHE_REFRESH_WARNING"
                }
                val finalNotes = buildList {
                    add(
                        "Atomically folded $totalNetNew net-new qualified sample(s) for single cached player into ${updatedCellDtos.size} cell(s) on patch '$resolvedPatch' with zero Riot API calls and zero Redis SCANs."
                    )
                    if (postCommitCacheWarnings.isNotEmpty()) {
                        add(
                            "Database transaction committed, but post-commit Redis cache refresh/eviction encountered warning(s): ${postCommitCacheWarnings.joinToString("; ")}."
                        )
                    }
                }
                return CohortCachedPlayerIngestionResultDto(
                    region = normalizedRegion,
                    targetPatch = resolvedPatch,
                    status = finalStatus,
                    playerHash = playerHash,
                    tier = resolvedRankSnapshot.tier,
                    inspectedMatchIdsCount = candidateMatchIds.size,
                    qualifiedSamplesExtracted = extractedSamples.size,
                    netNewSamplesPersisted = totalNetNew,
                    updatedCells = updatedCellDtos,
                    excludedWrongPatchMatches = excludedWrongPatchMatches,
                    excludedStaleOrSkewMatches = excludedStaleOrSkewMatches,
                    excludedNonSoloOrRemakeMatches = excludedNonSoloOrRemakeMatches,
                    excludedIneligibleRoleMatches = excludedIneligibleRoleMatches,
                    missingOrUncachedMatches = missingOrUncachedMatches,
                    memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                    notes = finalNotes
                )
            } finally {
                releaseCollectorProcessLock(normalizedRegion)
            }
        } finally {
            releaseRegionWriteGate(normalizedRegion)
        }
    }

    fun acquireCollectorProbeLock(region: String, ttl: Duration = Duration.ofSeconds(30)): Boolean {
        val normalizedRegion = region.lowercase().trim()
        return redisCacheService.setIfAbsent("lock:cohort:collector:probe:$normalizedRegion", "PROBING", ttl)
    }

    fun releaseCollectorProbeLock(region: String) {
        val normalizedRegion = region.lowercase().trim()
        redisCacheService.delete("lock:cohort:collector:probe:$normalizedRegion")
    }

    /**
     * Guarded, bounded diagnostic probe from a cached regional seed (`euw1` by default).
     * - Purpose: Observe real Riot `X-App-Rate-Limit`, `X-App-Rate-Limit-Count`, `X-Method-Rate-Limit`, and
     *   `X-Method-Rate-Limit-Count` headers in the SAME backend JVM process BEFORE enabling bulk network collection
     *   (`cohort.network-collection.enabled` can remain `false`).
     * - Strictly bounded to AT MOST 1 actual HTTP attempt (`maxRetries = 0`, zero hidden retries) per missing required endpoint
     *   (`league-v4-entries-by-puuid`, `match-v5-ids-by-puuid`, `match-v5-match-by-id` -> max 3 HTTP attempts total;
     *   0 HTTP attempts for any endpoint already verified in [RiotApiRateLimiter]).
     * - Immediately stops on the first `429 TooManyRequests` honoring `Retry-After` (with zero hidden retries),
     *   or aborts before any call if memory headroom is near cap (`PAUSED_MEMORY_HEADROOM`), if foreground user traffic
     *   is active (`foregroundYieldActive` / `activeUserRequests > 0`), if a `429 Retry-After` / `service` backoff is active,
     *   or if verified buckets lack LOW-priority headroom.
     * - Reports actual HTTP attempts (`totalHttpAttemptsMade` and `httpAttemptsByEndpoint`) separately from wrapper calls.
     */
    suspend fun runBoundedDiagnosticRateLimitProbe(
        region: String = "euw1",
        targetPatch: String? = null,
        explicitSeedPuuid: String? = null,
        explicitSeedMatchId: String? = null
    ): CohortRateLimitProbeResultDto {
        val normalizedRegion = region.lowercase().trim()
        val cleanPatch = targetPatch?.trim()?.takeIf { it.isNotBlank() }
        val nowInstant = Instant.ofEpochMilli(timeProvider.now())
        val zeroAttemptsMap = REQUIRED_COLLECTOR_ENDPOINTS.associateWith { 0 }

        if (!isValidRegion(normalizedRegion) || !isValidPatchOrNull(cleanPatch)) {
            return CohortRateLimitProbeResultDto(
                region = normalizedRegion,
                probeStatus = "INVALID_PARAMETERS",
                maxCallsPerEndpoint = 1,
                maxHttpAttemptsPerEndpoint = 1,
                maxRetriesConfigured = 0,
                totalProbeCallsMade = 0,
                totalHttpAttemptsMade = 0,
                httpAttemptsByEndpoint = zeroAttemptsMap,
                stoppedOnRateLimit429 = false,
                probedAt = nowInstant,
                rateLimitVerification = getLiveRateLimitVerification(normalizedRegion),
                memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                notes = listOf("Invalid region or patch format; zero Redis or Riot HTTP attempts executed.")
            )
        }

        // Pre-probe memory safety gate: refuse to scan or probe if memory is near the 512MB container cap
        val initialMemSnap = getMemoryHeadroomSnapshot()
        if (!initialMemSnap.hasHeadroomForLowPriority) {
            val existingCp = getCollectorCheckpoint(normalizedRegion, cleanPatch)
                ?: if (cleanPatch != null) getCollectorCheckpoint(normalizedRegion, null) else null
            val memPausedCp = existingCp?.copy(
                pausedForMemoryHeadroomCount = existingCp.pausedForMemoryHeadroomCount + 1,
                lastStopReason = "PAUSED_MEMORY_HEADROOM",
                updatedAt = Instant.ofEpochMilli(timeProvider.now())
            )
            if (memPausedCp != null) {
                saveCollectorCheckpoint(memPausedCp)
            }
            return CohortRateLimitProbeResultDto(
                region = normalizedRegion,
                probeStatus = "PAUSED_MEMORY_HEADROOM",
                maxCallsPerEndpoint = 1,
                maxHttpAttemptsPerEndpoint = 1,
                maxRetriesConfigured = 0,
                totalProbeCallsMade = 0,
                totalHttpAttemptsMade = 0,
                httpAttemptsByEndpoint = zeroAttemptsMap,
                stoppedOnRateLimit429 = false,
                endpointOutcomes = REQUIRED_COLLECTOR_ENDPOINTS.associateWith { "PAUSED_MEMORY_HEADROOM" },
                probedAt = Instant.ofEpochMilli(timeProvider.now()),
                rateLimitVerification = getLiveRateLimitVerification(normalizedRegion),
                memoryHeadroom = initialMemSnap,
                checkpoint = memPausedCp,
                notes = listOf(
                    "Memory headroom safety gate triggered (effectiveUtilizationRatio=${initialMemSnap.effectiveUtilizationRatio} >= ${initialMemSnap.maxAllowedUtilizationRatio} or free=${initialMemSnap.estimatedFreeHeadroomBytes} < ${initialMemSnap.minRequiredFreeBytes}); 0 HTTP attempts made."
                )
            )
        }

        // 1. Initialize baseline checkpoint from compact persisted cells (zero full-cache profile/match scans during probe)
        var checkpoint = getCollectorCheckpoint(normalizedRegion, cleanPatch)
            ?: if (cleanPatch != null) getCollectorCheckpoint(normalizedRegion, null) else null
        if (checkpoint == null) {
            val persistedCells = getPersistedCohortCells(normalizedRegion, cleanPatch)
            val effectivePatch = cleanPatch ?: persistedCells.firstOrNull()?.patch
            val patchSource = persistedCells.firstOrNull()?.patchSelectionSource
                ?: if (cleanPatch != null) "EXPLICIT_TARGET_PATCH" else "PERSISTED_CELLS_OR_DEFERRED"
            val candidates = discoverCandidatePuuidsFromCache(normalizedRegion, effectivePatch).take(MAX_CHECKPOINT_PENDING_PUUIDS)
            val cellProgress = buildAllTargetCellProgress(persistedCells)
            checkpoint = CohortCollectorCheckpointDto(
                region = normalizedRegion,
                targetPatch = effectivePatch,
                patchSelectionSource = patchSource,
                queueId = SOLO_QUEUE_ID,
                roles = listOf("TOP", "MIDDLE", "BOTTOM"),
                maxGamesPerPlayerCap = CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER,
                targetPlayersPerCell = CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE,
                targetGamesPerCell = CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE,
                processedPuuids = emptySet(),
                pendingCandidatePuuids = candidates,
                processedMatchIds = emptySet(),
                playerCellGameCounts = emptyMap(),
                cellProgress = cellProgress,
                cellsPassingQualityGate = cellProgress.values.count { it.passesQualityGate },
                targetCellsCount = TIER_ORDER.size * ELIGIBLE_ROLES.size,
                totalNetworkCallsMade = 0,
                lastStopReason = "CACHE_BASELINE_INITIALIZED",
                startedAt = nowInstant,
                updatedAt = nowInstant
            )
            saveCollectorCheckpoint(checkpoint)
        }

        // 2. If all required App + Method headers are already verified in this JVM, make 0 calls
        val preSnap = getLiveRateLimitVerification(normalizedRegion)
        if (preSnap.appLimitsVerifiedFromHeaders && preSnap.missingRequiredMethodEndpoints.isEmpty()) {
            return CohortRateLimitProbeResultDto(
                region = normalizedRegion,
                probeStatus = "ALREADY_VERIFIED_ZERO_CALLS",
                seedSource = "NONE_NEEDED",
                seedPuuidUsed = false,
                seedMatchIdUsed = false,
                maxCallsPerEndpoint = 1,
                maxHttpAttemptsPerEndpoint = 1,
                maxRetriesConfigured = 0,
                totalProbeCallsMade = 0,
                totalHttpAttemptsMade = 0,
                httpAttemptsByEndpoint = zeroAttemptsMap,
                stoppedOnRateLimit429 = false,
                endpointOutcomes = REQUIRED_COLLECTOR_ENDPOINTS.associateWith { "SKIPPED_ALREADY_VERIFIED" },
                probedAt = Instant.ofEpochMilli(timeProvider.now()),
                rateLimitVerification = preSnap,
                memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                checkpoint = checkpoint,
                notes = listOf(
                    "All required App and Method rate-limit headers are already verified in-process; 0 Riot HTTP attempts made."
                )
            )
        }

        // 3. Resolve a single seed PUUID (and optional cached match ID) from EUW Redis cache
        val (seedPuuid, seedSource) = resolveDiagnosticSeedPuuid(normalizedRegion, explicitSeedPuuid, checkpoint)
        val cachedMatchId = explicitSeedMatchId?.trim()?.takeIf { it.isNotBlank() }
            ?: resolveCachedMatchId(normalizedRegion)

        if (seedPuuid == null) {
            return CohortRateLimitProbeResultDto(
                region = normalizedRegion,
                probeStatus = "NO_CACHED_SEED_PUUID_AVAILABLE",
                seedSource = "NONE",
                seedPuuidUsed = false,
                seedMatchIdUsed = false,
                maxCallsPerEndpoint = 1,
                maxHttpAttemptsPerEndpoint = 1,
                maxRetriesConfigured = 0,
                totalProbeCallsMade = 0,
                totalHttpAttemptsMade = 0,
                httpAttemptsByEndpoint = zeroAttemptsMap,
                stoppedOnRateLimit429 = false,
                endpointOutcomes = REQUIRED_COLLECTOR_ENDPOINTS.associateWith { "SKIPPED_NO_SEED_PUUID" },
                probedAt = Instant.ofEpochMilli(timeProvider.now()),
                rateLimitVerification = preSnap,
                memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                checkpoint = checkpoint,
                notes = listOf(
                    "No cached PUUID found in Challenger leaderboard, profiles, rank snapshots, or matches for '$normalizedRegion'; 0 Riot HTTP attempts made."
                )
            )
        }

        fun evaluateProbePauseReason(): String? {
            if (!getMemoryHeadroomSnapshot().hasHeadroomForLowPriority) {
                return "PAUSED_MEMORY_HEADROOM"
            }
            val snap = getLiveRateLimitVerification(normalizedRegion)
            if (snap.foregroundYieldActive || snap.activeUserRequests > 0) {
                return "PAUSED_FOREGROUND_USER_REQUEST"
            }
            if (snap.serviceRateLimitActive || snap.retryAfterUntil != null) {
                return "PAUSED_RETRY_AFTER_BACKOFF"
            }
            if (snap.appLimitsVerifiedFromHeaders && !snap.appHasHeadroomForLowPriority) {
                return "PAUSED_RATE_LIMIT_HEADROOM"
            }
            if (snap.methodLimitsByEndpoint.values.any { !it.hasHeadroomForLowPriority }) {
                return "PAUSED_RATE_LIMIT_HEADROOM"
            }
            return null
        }

        val outcomes = LinkedHashMap<String, String>()
        val httpAttemptsByEndpoint = LinkedHashMap<String, Int>().apply {
            REQUIRED_COLLECTOR_ENDPOINTS.forEach { put(it, 0) }
        }
        var callsMade = 0
        var totalHttpAttempts = 0
        var stoppedOn429 = false
        var usedMatchId = false
        var probedMatchId: String? = null
        var abortedReason: String? = null

        // Step A: Probe league-v4-entries-by-puuid (max 1 HTTP attempt, maxRetries=0)
        val snapBeforeLeague = getLiveRateLimitVerification(normalizedRegion)
        if (snapBeforeLeague.appLimitsVerifiedFromHeaders &&
            "league-v4-entries-by-puuid" !in snapBeforeLeague.missingRequiredMethodEndpoints
        ) {
            outcomes["league-v4-entries-by-puuid"] = "SKIPPED_ALREADY_VERIFIED"
        } else {
            val pause = evaluateProbePauseReason()
            if (pause != null) {
                outcomes["league-v4-entries-by-puuid"] = pause
                abortedReason = pause
            } else {
                val attemptCounter = java.util.concurrent.atomic.AtomicInteger(0)
                val failureHolder = java.util.concurrent.atomic.AtomicReference<String?>(null)
                val entry = riotApiService.fetchLeagueRankLowPriority(
                    puuid = seedPuuid,
                    region = normalizedRegion,
                    maxRetries = 0,
                    httpAttemptCounter = attemptCounter,
                    failureReasonHolder = failureHolder
                )
                val attemptsUsed = attemptCounter.get().coerceAtLeast(1)
                callsMade++
                totalHttpAttempts += attemptsUsed
                httpAttemptsByEndpoint["league-v4-entries-by-puuid"] = attemptsUsed

                val fetchedTier = entry?.tier?.uppercase()?.trim()?.takeIf { it in TIER_ORDER }
                if (fetchedTier != null && entry.queueType == "RANKED_SOLO_5x5") {
                    cacheRankSnapshot(
                        region = normalizedRegion,
                        puuid = seedPuuid,
                        tier = fetchedTier,
                        rank = entry.rank,
                        leaguePoints = entry.leaguePoints,
                        snapshotAt = Instant.ofEpochMilli(timeProvider.now())
                    )
                }
                val snapAfterLeague = getLiveRateLimitVerification(normalizedRegion)
                when {
                    failureHolder.get() == "HTTP_429_TOO_MANY_REQUESTS" ||
                        snapAfterLeague.serviceRateLimitActive ||
                        snapAfterLeague.retryAfterUntil != null -> {
                        outcomes["league-v4-entries-by-puuid"] = "STOPPED_ON_FIRST_429_RETRY_AFTER"
                        stoppedOn429 = true
                        abortedReason = "STOPPED_ON_FIRST_429_RETRY_AFTER"
                    }
                    failureHolder.get() == "NETWORK_TIMEOUT" -> {
                        outcomes["league-v4-entries-by-puuid"] = "STOPPED_ON_FIRST_TIMEOUT_NO_RETRY"
                        abortedReason = "STOPPED_ON_FIRST_TIMEOUT_NO_RETRY"
                    }
                    "league-v4-entries-by-puuid" in snapAfterLeague.verifiedMethodEndpoints -> {
                        outcomes["league-v4-entries-by-puuid"] = "PROBED_1_CALL_VERIFIED"
                    }
                    else -> {
                        outcomes["league-v4-entries-by-puuid"] = "PROBED_1_CALL_HEADERS_MISSING"
                    }
                }
            }
        }

        // Step B: Probe match-v5-ids-by-puuid (max 1 HTTP attempt, count=1, maxRetries=0)
        if (abortedReason == null) {
            val snapBeforeIds = getLiveRateLimitVerification(normalizedRegion)
            if (snapBeforeIds.appLimitsVerifiedFromHeaders &&
                "match-v5-ids-by-puuid" !in snapBeforeIds.missingRequiredMethodEndpoints &&
                cachedMatchId != null
            ) {
                outcomes["match-v5-ids-by-puuid"] = "SKIPPED_ALREADY_VERIFIED"
            } else if (snapBeforeIds.appLimitsVerifiedFromHeaders &&
                "match-v5-ids-by-puuid" !in snapBeforeIds.missingRequiredMethodEndpoints &&
                "match-v5-match-by-id" !in snapBeforeIds.missingRequiredMethodEndpoints
            ) {
                outcomes["match-v5-ids-by-puuid"] = "SKIPPED_ALREADY_VERIFIED"
            } else {
                val pause = evaluateProbePauseReason()
                if (pause != null) {
                    outcomes["match-v5-ids-by-puuid"] = pause
                    abortedReason = pause
                } else {
                    val attemptCounter = java.util.concurrent.atomic.AtomicInteger(0)
                    val failureHolder = java.util.concurrent.atomic.AtomicReference<String?>(null)
                    val ids = riotApiService.getMatchIdsByPuuidLowPriority(
                        puuid = seedPuuid,
                        region = normalizedRegion,
                        queueId = SOLO_QUEUE_ID,
                        count = 1,
                        start = 0,
                        maxRetries = 0,
                        httpAttemptCounter = attemptCounter,
                        failureReasonHolder = failureHolder
                    ).orEmpty()
                    val attemptsUsed = attemptCounter.get().coerceAtLeast(1)
                    callsMade++
                    totalHttpAttempts += attemptsUsed
                    httpAttemptsByEndpoint["match-v5-ids-by-puuid"] = attemptsUsed
                    probedMatchId = ids.firstOrNull()?.trim()?.takeIf { it.isNotBlank() }

                    val snapAfterIds = getLiveRateLimitVerification(normalizedRegion)
                    when {
                        failureHolder.get() == "HTTP_429_TOO_MANY_REQUESTS" ||
                            snapAfterIds.serviceRateLimitActive ||
                            snapAfterIds.retryAfterUntil != null -> {
                            outcomes["match-v5-ids-by-puuid"] = "STOPPED_ON_FIRST_429_RETRY_AFTER"
                            stoppedOn429 = true
                            abortedReason = "STOPPED_ON_FIRST_429_RETRY_AFTER"
                        }
                        failureHolder.get() == "NETWORK_TIMEOUT" -> {
                            outcomes["match-v5-ids-by-puuid"] = "STOPPED_ON_FIRST_TIMEOUT_NO_RETRY"
                            abortedReason = "STOPPED_ON_FIRST_TIMEOUT_NO_RETRY"
                        }
                        "match-v5-ids-by-puuid" in snapAfterIds.verifiedMethodEndpoints -> {
                            outcomes["match-v5-ids-by-puuid"] = "PROBED_1_CALL_VERIFIED"
                        }
                        else -> {
                            outcomes["match-v5-ids-by-puuid"] = "PROBED_1_CALL_HEADERS_MISSING"
                        }
                    }
                }
            }
        } else {
            outcomes["match-v5-ids-by-puuid"] = "SKIPPED_DUE_TO_$abortedReason"
        }

        // Step C: Probe match-v5-match-by-id (max 1 HTTP attempt, maxRetries=0)
        if (abortedReason == null) {
            val snapBeforeMatch = getLiveRateLimitVerification(normalizedRegion)
            if (snapBeforeMatch.appLimitsVerifiedFromHeaders &&
                "match-v5-match-by-id" !in snapBeforeMatch.missingRequiredMethodEndpoints
            ) {
                outcomes["match-v5-match-by-id"] = "SKIPPED_ALREADY_VERIFIED"
            } else {
                val matchIdToProbe = probedMatchId ?: cachedMatchId
                if (matchIdToProbe == null) {
                    outcomes["match-v5-match-by-id"] = "SKIPPED_NO_SEED_MATCH_ID"
                } else {
                    val pause = evaluateProbePauseReason()
                    if (pause != null) {
                        outcomes["match-v5-match-by-id"] = pause
                        abortedReason = pause
                    } else {
                        val attemptCounter = java.util.concurrent.atomic.AtomicInteger(0)
                        val failureHolder = java.util.concurrent.atomic.AtomicReference<String?>(null)
                        val match = riotApiService.getMatchByIdLowPriority(
                            matchId = matchIdToProbe,
                            region = normalizedRegion,
                            maxRetries = 0,
                            httpAttemptCounter = attemptCounter,
                            failureReasonHolder = failureHolder
                        )
                        val attemptsUsed = attemptCounter.get().coerceAtLeast(1)
                        callsMade++
                        totalHttpAttempts += attemptsUsed
                        httpAttemptsByEndpoint["match-v5-match-by-id"] = attemptsUsed
                        usedMatchId = true
                        if (match != null) {
                            redisCacheService.set("match:$normalizedRegion:$matchIdToProbe", match, MATCH_CACHE_TTL)
                            indexResolvedCollectorMatchesSafely(listOf(match), normalizedRegion)
                        }
                        val snapAfterMatch = getLiveRateLimitVerification(normalizedRegion)
                        when {
                            failureHolder.get() == "HTTP_429_TOO_MANY_REQUESTS" ||
                                snapAfterMatch.serviceRateLimitActive ||
                                snapAfterMatch.retryAfterUntil != null -> {
                                outcomes["match-v5-match-by-id"] = "STOPPED_ON_FIRST_429_RETRY_AFTER"
                                stoppedOn429 = true
                                abortedReason = "STOPPED_ON_FIRST_429_RETRY_AFTER"
                            }
                            failureHolder.get() == "NETWORK_TIMEOUT" -> {
                                outcomes["match-v5-match-by-id"] = "STOPPED_ON_FIRST_TIMEOUT_NO_RETRY"
                                abortedReason = "STOPPED_ON_FIRST_TIMEOUT_NO_RETRY"
                            }
                            "match-v5-match-by-id" in snapAfterMatch.verifiedMethodEndpoints -> {
                                outcomes["match-v5-match-by-id"] = "PROBED_1_CALL_VERIFIED"
                            }
                            else -> {
                                outcomes["match-v5-match-by-id"] = "PROBED_1_CALL_HEADERS_MISSING"
                            }
                        }
                    }
                }
            }
        } else {
            outcomes["match-v5-match-by-id"] = "SKIPPED_DUE_TO_$abortedReason"
        }

        val finalSnap = getLiveRateLimitVerification(normalizedRegion)
        val finalMemSnap = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false)
        val finalStatus = when {
            abortedReason != null -> abortedReason
            finalSnap.appLimitsVerifiedFromHeaders && finalSnap.missingRequiredMethodEndpoints.isEmpty() ->
                "ALL_REQUIRED_HEADERS_VERIFIED"
            else -> "PARTIAL_HEADERS_OBSERVED"
        }

        val updatedCheckpoint = checkpoint.copy(
            totalNetworkCallsMade = checkpoint.totalNetworkCallsMade + totalHttpAttempts,
            pausedForRetryAfterCount = checkpoint.pausedForRetryAfterCount + if (stoppedOn429) 1 else 0,
            pausedForMemoryHeadroomCount = checkpoint.pausedForMemoryHeadroomCount + if (abortedReason == "PAUSED_MEMORY_HEADROOM") 1 else 0,
            lastStopReason = when {
                stoppedOn429 -> "PAUSED_RETRY_AFTER_BACKOFF"
                abortedReason == "PAUSED_MEMORY_HEADROOM" -> "PAUSED_MEMORY_HEADROOM"
                else -> checkpoint.lastStopReason
            },
            updatedAt = Instant.ofEpochMilli(timeProvider.now())
        )
        saveCollectorCheckpoint(updatedCheckpoint)

        return CohortRateLimitProbeResultDto(
            region = normalizedRegion,
            probeStatus = finalStatus,
            seedSource = seedSource,
            seedPuuidUsed = true,
            seedMatchIdUsed = usedMatchId,
            maxCallsPerEndpoint = 1,
            maxHttpAttemptsPerEndpoint = 1,
            maxRetriesConfigured = 0,
            totalProbeCallsMade = callsMade,
            totalHttpAttemptsMade = totalHttpAttempts,
            httpAttemptsByEndpoint = httpAttemptsByEndpoint,
            stoppedOnRateLimit429 = stoppedOn429,
            endpointOutcomes = outcomes,
            probedAt = Instant.ofEpochMilli(timeProvider.now()),
            rateLimitVerification = finalSnap,
            memoryHeadroom = finalMemSnap,
            checkpoint = updatedCheckpoint,
            notes = listOf(
                "Bounded diagnostic probe executed in-process with maxRetries=0 (max 1 actual HTTP attempt per required endpoint, wrapperCalls=$callsMade, totalHttpAttempts=$totalHttpAttempts, stoppedOn429=$stoppedOn429).",
                "Bulk network collection remains ${if (networkCollectionEnabled) "ENABLED" else "DISABLED (cohort.network-collection.enabled=false)"}."
            )
        )
    }

    private fun resolveDiagnosticSeedPuuid(
        region: String,
        explicitSeedPuuid: String?,
        checkpoint: CohortCollectorCheckpointDto?
    ): Pair<String?, String> {
        val explicit = explicitSeedPuuid?.trim()?.takeIf { it.isNotBlank() }
        if (explicit != null) return explicit to "EXPLICIT_OPERATOR_SEED"

        val lbKeys = listOf(
            "leaderboard:$region::RANKED_SOLO_5x5",
            "leaderboard:$region:RANKED_SOLO_5x5"
        )
        for (lbKey in lbKeys) {
            val lb = redisCacheService.get(lbKey, CachedLeaderboardDto::class.java)
            val puuid = lb?.leaderboard?.entries?.firstOrNull { !it.puuid.isNullOrBlank() }?.puuid?.trim()
            if (!puuid.isNullOrBlank()) return puuid to "CACHED_CHALLENGER_LEADERBOARD"
        }

        val fromCheckpoint = checkpoint?.pendingCandidatePuuids?.firstOrNull { it.isNotBlank() }
            ?: checkpoint?.processedPuuids?.firstOrNull { it.isNotBlank() }
        if (!fromCheckpoint.isNullOrBlank()) return fromCheckpoint.trim() to "CACHED_COLLECTOR_CHECKPOINT"

        val profileKey = redisCacheService.scanKeys("player:profile:$region:*", maxKeys = 20).firstOrNull()
        if (profileKey != null) {
            val puuid = profileKey.substringAfterLast(":").trim()
            if (puuid.isNotBlank()) return puuid to "CACHED_SUMMONER_PROFILE"
        }

        val snapKey = redisCacheService.scanKeys("cohort:rank:snapshot:$region:*", maxKeys = 20).firstOrNull()
        if (snapKey != null) {
            val puuid = snapKey.substringAfterLast(":").trim()
            if (puuid.isNotBlank()) return puuid to "CACHED_RANK_SNAPSHOT"
        }

        val matchKeys = redisCacheService.scanKeys("match:$region:*", maxKeys = 10)
        if (matchKeys.isNotEmpty()) {
            val matches = redisCacheService.multiGet(matchKeys, MatchDto::class.java).values.filterNotNull()
            for (m in matches) {
                val p = m.info?.participants?.firstOrNull { !it.puuid.isNullOrBlank() }?.puuid?.trim()
                if (!p.isNullOrBlank()) return p to "CACHED_MATCH_PARTICIPANT"
            }
        }
        return null to "NONE"
    }

    private fun resolveCachedMatchId(region: String): String? {
        val matchKey = redisCacheService.scanKeys("match:$region:*", maxKeys = 10).firstOrNull() ?: return null
        return matchKey.substringAfterLast(":").trim().takeIf { it.isNotBlank() }
    }

    fun getCollectorCheckpoint(region: String, targetPatch: String? = null): CohortCollectorCheckpointDto? {
        val normalizedRegion = region.lowercase().trim()
        val cleanPatch = targetPatch?.trim()?.takeIf { it.isNotBlank() }
        val key = collectorCheckpointKey(normalizedRegion, cleanPatch)
        val cached = redisCacheService.get(key, CohortCollectorCheckpointDto::class.java)
        if (cached != null) return cached

        val repo = cohortCollectorCheckpointRepository ?: return null
        return try {
            val entity = if (cleanPatch != null) {
                repo.findByRegionAndTargetPatchAndQueueId(normalizedRegion, cleanPatch, SOLO_QUEUE_ID)
            } else {
                repo.findByRegionAndTargetPatchAndQueueId(normalizedRegion, "latest", SOLO_QUEUE_ID)
                    ?: repo.findFirstByRegionAndQueueIdOrderByUpdatedAtDesc(normalizedRegion, SOLO_QUEUE_ID)
            } ?: return null

            val restored = objectMapper.readValue(entity.checkpointJson, CohortCollectorCheckpointDto::class.java)
            redisCacheService.set(key, restored, MAX_RANK_SNAPSHOT_AGE)
            if (restored.targetPatch != null) {
                redisCacheService.set(
                    collectorCheckpointKey(normalizedRegion, restored.targetPatch),
                    restored,
                    MAX_RANK_SNAPSHOT_AGE
                )
            }
            restored
        } catch (e: Exception) {
            logger.warn("Failed to restore collector checkpoint from Postgres for {} {}: {}", normalizedRegion, cleanPatch ?: "latest", e.message)
            null
        }
    }

    fun saveCollectorCheckpoint(checkpoint: CohortCollectorCheckpointDto) {
        val normalizedRegion = checkpoint.region.lowercase().trim()
        val cleanPatch = checkpoint.targetPatch?.trim()?.takeIf { it.isNotBlank() }
        val primaryKey = collectorCheckpointKey(normalizedRegion, cleanPatch)
        redisCacheService.set(primaryKey, checkpoint, MAX_RANK_SNAPSHOT_AGE)
        if (cleanPatch != null) {
            redisCacheService.set(collectorCheckpointKey(normalizedRegion, null), checkpoint, MAX_RANK_SNAPSHOT_AGE)
        }
        persistCollectorCheckpointToPostgres(normalizedRegion, cleanPatch, checkpoint)
    }

    private fun persistCollectorCheckpointToPostgres(
        normalizedRegion: String,
        cleanPatch: String?,
        checkpoint: CohortCollectorCheckpointDto
    ) {
        val repo = cohortCollectorCheckpointRepository ?: return
        try {
            val patchKey = cleanPatch ?: "latest"
            val json = objectMapper.writeValueAsString(checkpoint)
            val upsertKeys = if (cleanPatch != null) listOf(cleanPatch, "latest") else listOf("latest")
            for (pKey in upsertKeys) {
                val existing = repo.findByRegionAndTargetPatchAndQueueId(normalizedRegion, pKey, checkpoint.queueId)
                val entity = existing ?: CohortCollectorCheckpointEntity(
                    region = normalizedRegion,
                    targetPatch = pKey,
                    queueId = checkpoint.queueId
                )
                entity.lastStopReason = checkpoint.lastStopReason
                entity.totalNetworkCallsMade = checkpoint.totalNetworkCallsMade
                entity.processedPuuidsCount = checkpoint.processedPuuids.size
                entity.pendingCandidatesCount = checkpoint.pendingCandidatePuuids.size
                entity.cellsPassingQualityGate = checkpoint.cellsPassingQualityGate
                entity.checkpointJson = json
                entity.startedAt = checkpoint.startedAt
                entity.updatedAt = checkpoint.updatedAt
                repo.save(entity)
            }
            checkpointDbWriteCount.incrementAndGet()
        } catch (e: Exception) {
            logger.warn("Failed to persist collector checkpoint to Postgres for {} {}: {}", normalizedRegion, cleanPatch ?: "latest", e.message)
        }
    }

    fun cacheRankSnapshot(
        region: String,
        puuid: String,
        tier: String,
        rank: String? = null,
        leaguePoints: Int? = null,
        snapshotAt: Instant = Instant.ofEpochMilli(timeProvider.now())
    ) {
        val normalizedRegion = region.lowercase().trim()
        val cleanPuuid = puuid.trim()
        val cleanTier = tier.uppercase().trim()
        if (cleanPuuid.isBlank() || cleanTier !in TIER_ORDER) return
        val dto = CohortRankSnapshotDto(
            puuid = cleanPuuid,
            region = normalizedRegion,
            tier = cleanTier,
            rank = rank,
            leaguePoints = leaguePoints,
            queueType = "RANKED_SOLO_5x5",
            snapshotAt = snapshotAt
        )
        redisCacheService.set("cohort:rank:snapshot:$normalizedRegion:$cleanPuuid", dto, MAX_RANK_SNAPSHOT_AGE)
    }

    private fun getFreshCachedTierForPuuid(
        region: String,
        puuid: String,
        minSnapshotInstant: Instant
    ): String? {
        val snap = redisCacheService.get("cohort:rank:snapshot:$region:$puuid", CohortRankSnapshotDto::class.java)
        if (snap != null && snap.queueType == "RANKED_SOLO_5x5" && !snap.snapshotAt.isBefore(minSnapshotInstant)) {
            val t = snap.tier.uppercase().trim()
            if (t in TIER_ORDER) return t
        }
        val profile = redisCacheService.get("player:profile:$region:$puuid", SummonerProfileDto::class.java)
        val refreshed = profile?.lastRefreshed
        val soloRank = profile?.soloQueueRank
        if (refreshed != null && !refreshed.isBefore(minSnapshotInstant) &&
            (soloRank?.queueType == null || soloRank.queueType == "RANKED_SOLO_5x5")
        ) {
            val t = soloRank?.tier?.uppercase()?.trim()
            if (t != null && t in TIER_ORDER) return t
        }
        val lbKeys = listOf("leaderboard:$region::RANKED_SOLO_5x5", "leaderboard:$region:RANKED_SOLO_5x5")
        for (lbKey in lbKeys) {
            val cachedLb = redisCacheService.get(lbKey, CachedLeaderboardDto::class.java) ?: continue
            val lbRefreshed = cachedLb.lastRefreshed ?: continue
            if (!lbRefreshed.isBefore(minSnapshotInstant)) {
                val hasPlayer = cachedLb.leaderboard?.entries?.any { it.puuid == puuid } == true
                if (hasPlayer) {
                    val lbTier = cachedLb.leaderboard?.tier?.uppercase()?.trim()?.takeIf { it in TIER_ORDER } ?: "CHALLENGER"
                    return lbTier
                }
            }
        }
        return null
    }

    private fun discoverCandidatePuuidsFromCache(region: String, targetPatch: String?): List<String> {
        val discovered = LinkedHashSet<String>()
        val lbKeys = listOf("leaderboard:$region::RANKED_SOLO_5x5", "leaderboard:$region:RANKED_SOLO_5x5")
        for (lbKey in lbKeys) {
            val cachedLb = redisCacheService.get(lbKey, CachedLeaderboardDto::class.java) ?: continue
            for (entry in cachedLb.leaderboard?.entries.orEmpty()) {
                val pid = entry.puuid?.trim()?.takeIf { it.isNotBlank() } ?: continue
                if (discovered.size < MAX_CHECKPOINT_PENDING_PUUIDS) discovered.add(pid)
            }
        }
        val profileKeys = redisCacheService.scanKeys("player:profile:$region:*", maxKeys = MAX_SCAN_KEYS_PER_NAMESPACE)
        for (key in profileKeys) {
            val puuid = key.substringAfterLast(":").trim()
            if (puuid.isNotBlank() && discovered.size < MAX_CHECKPOINT_PENDING_PUUIDS) discovered.add(puuid)
        }
        val snapKeys = redisCacheService.scanKeys("cohort:rank:snapshot:$region:*", maxKeys = MAX_SCAN_KEYS_PER_NAMESPACE)
        for (key in snapKeys) {
            val puuid = key.substringAfterLast(":").trim()
            if (puuid.isNotBlank() && discovered.size < MAX_CHECKPOINT_PENDING_PUUIDS) discovered.add(puuid)
        }
        if (discovered.isEmpty()) {
            val matchKeys = redisCacheService.scanKeys("match:$region:*", maxKeys = 20)
            chunkLoop@ for (chunk in matchKeys.chunked(MATCH_SCAN_CHUNK_SIZE)) {
                if (discovered.size >= MAX_CHECKPOINT_PENDING_PUUIDS || !getMemoryHeadroomSnapshot().hasHeadroomForLowPriority) {
                    break@chunkLoop
                }
                val chunkMatches = redisCacheService.multiGet(chunk, MatchDto::class.java).values.filterNotNull()
                for (m in chunkMatches) {
                    val info = m.info ?: continue
                    if (info.queueId != SOLO_QUEUE_ID) continue
                    val p = extractMajorMinorPatch(info.gameVersion)
                    if (targetPatch != null && p != targetPatch) continue
                    for (part in info.participants) {
                        val role = resolveNormalizedRole(part)
                        val pid = part.puuid?.takeIf { it.isNotBlank() }
                        if (role in ELIGIBLE_ROLES && pid != null && discovered.size < MAX_CHECKPOINT_PENDING_PUUIDS) {
                            discovered.add(pid)
                        }
                    }
                }
            }
        }
        return discovered.toList()
    }

    private fun buildAllTargetCellProgress(
        computedCells: List<CohortBenchmarkCellDto>
    ): Map<String, CohortCellProgressDto> {
        val byKey = computedCells.associateBy { "${it.tier.uppercase()}:${it.role.uppercase()}" }
        val result = LinkedHashMap<String, CohortCellProgressDto>()
        for (tier in TIER_ORDER) {
            for (role in listOf("TOP", "MIDDLE", "BOTTOM")) {
                val key = "$tier:$role"
                val cell = byKey[key]
                val players = cell?.distinctPlayers ?: 0
                val games = cell?.eligibleGames ?: 0
                val passes = cell?.passesQualityGate == true ||
                    (players >= CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE &&
                        games >= CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE)
                result[key] = CohortCellProgressDto(
                    tier = tier,
                    role = role,
                    distinctPlayers = players,
                    eligibleGames = games,
                    targetPlayers = CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE,
                    targetGames = CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE,
                    passesQualityGate = passes,
                    deficitPlayers = (CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE - players).coerceAtLeast(0),
                    deficitGames = (CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE - games).coerceAtLeast(0)
                )
            }
        }
        return result
    }

    private fun mergeCellProgressWithPlayerCounts(
        base: Map<String, CohortCellProgressDto>,
        playerCountsByCell: Map<String, Int>
    ): Map<String, CohortCellProgressDto> {
        if (playerCountsByCell.isEmpty()) return base
        val playersPerCell = HashMap<String, Int>()
        val gamesPerCell = HashMap<String, Int>()
        for ((entryKey, games) in playerCountsByCell) {
            if (games <= 0) continue
            val firstColon = entryKey.indexOf(':')
            if (firstColon <= 0) continue
            val secondColon = entryKey.indexOf(':', firstColon + 1)
            val cellKey = if (secondColon > firstColon) entryKey.substring(0, secondColon) else entryKey
            playersPerCell[cellKey] = (playersPerCell[cellKey] ?: 0) + 1
            gamesPerCell[cellKey] = (gamesPerCell[cellKey] ?: 0) + games
        }
        val merged = LinkedHashMap<String, CohortCellProgressDto>(base.size)
        for ((key, progress) in base) {
            val mapPlayers = playersPerCell[key] ?: 0
            val mapGames = gamesPerCell[key] ?: 0
            if (mapPlayers <= 0 && mapGames <= 0) {
                merged[key] = progress
            } else {
                val newPlayers = maxOf(progress.distinctPlayers, mapPlayers)
                val newGames = maxOf(progress.eligibleGames, mapGames)
                val passes = progress.passesQualityGate ||
                    (newPlayers >= progress.targetPlayers && newGames >= progress.targetGames)
                merged[key] = progress.copy(
                    distinctPlayers = newPlayers,
                    eligibleGames = newGames,
                    passesQualityGate = passes,
                    deficitPlayers = (progress.targetPlayers - newPlayers).coerceAtLeast(0),
                    deficitGames = (progress.targetGames - newGames).coerceAtLeast(0)
                )
            }
        }
        return merged
    }

    private fun collectorCheckpointKey(region: String, patch: String?): String =
        "cohort:collector:checkpoint:${region.lowercase()}:${patch ?: "latest"}"


    private fun persistDeidentifiedCells(
        region: String,
        patch: String,
        cellsToSaveInDb: List<CohortBenchmarkCellDto>,
        allCellsForCache: List<CohortBenchmarkCellDto> = cellsToSaveInDb
    ) {
        if (allCellsForCache.isNotEmpty()) {
            try {
                val cacheKey = benchmarkCacheKey(region, patch)
                redisCacheService.set(cacheKey, allCellsForCache, BENCHMARK_CACHE_TTL)
            } catch (e: Exception) {
                logger.warn("Failed to cache cohort benchmark cells in Redis for {} {}: {}", region, patch, e.message)
            }
        }

        if (cellsToSaveInDb.isEmpty()) return

        try {
            for (cell in cellsToSaveInDb) {
                val metricsJson = objectMapper.writeValueAsString(cell.metrics)
                val existing = cohortBenchmarkCellRepository.findByRegionAndPatchAndQueueIdAndTierAndRole(
                    region = cell.region,
                    patch = cell.patch,
                    queueId = cell.queueId,
                    tier = cell.tier,
                    role = cell.role
                )
                if (existing != null) {
                    existing.distinctPlayers = cell.distinctPlayers
                    existing.eligibleGames = cell.eligibleGames
                    existing.maxGamesPerPlayerCap = cell.maxGamesPerPlayerCap
                    existing.excludedOverPlayerCapGames = cell.excludedOverPlayerCapGames
                    existing.passesQualityGate = cell.passesQualityGate
                    existing.colorBandsEnabled = cell.colorBandsEnabled
                    existing.earliestRankSnapshotAt = cell.earliestRankSnapshotAt
                    existing.latestRankSnapshotAt = cell.latestRankSnapshotAt
                    existing.computedAt = cell.computedAt
                    existing.metricsJson = metricsJson
                    cohortBenchmarkCellRepository.save(existing)
                } else {
                    cohortBenchmarkCellRepository.save(
                        CohortBenchmarkCellEntity(
                            region = cell.region,
                            patch = cell.patch,
                            queueId = cell.queueId,
                            tier = cell.tier,
                            role = cell.role,
                            distinctPlayers = cell.distinctPlayers,
                            eligibleGames = cell.eligibleGames,
                            maxGamesPerPlayerCap = cell.maxGamesPerPlayerCap,
                            excludedOverPlayerCapGames = cell.excludedOverPlayerCapGames,
                            passesQualityGate = cell.passesQualityGate,
                            colorBandsEnabled = cell.colorBandsEnabled,
                            earliestRankSnapshotAt = cell.earliestRankSnapshotAt,
                            latestRankSnapshotAt = cell.latestRankSnapshotAt,
                            computedAt = cell.computedAt,
                            metricsJson = metricsJson
                        )
                    )
                }
                benchmarkCellDbWriteCount.incrementAndGet()
            }
        } catch (e: Exception) {
            logger.warn("Failed to persist cohort benchmark cells in DB for {} {}: {}", region, patch, e.message)
        }
    }

    private fun entityToDto(entity: CohortBenchmarkCellEntity): CohortBenchmarkCellDto? {
        return try {
            val metrics = objectMapper.readValue(entity.metricsJson, CohortMetricsBundleDto::class.java)
            val gateStatus = if (entity.passesQualityGate) {
                "READY_FOR_COLOR_BANDS"
            } else {
                "INSUFFICIENT_SAMPLE (players=${entity.distinctPlayers}/${CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE}, games=${entity.eligibleGames}/${CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE})"
            }
            CohortBenchmarkCellDto(
                region = entity.region,
                patch = entity.patch,
                queueId = entity.queueId,
                tier = entity.tier,
                role = entity.role,
                distinctPlayers = entity.distinctPlayers,
                eligibleGames = entity.eligibleGames,
                maxGamesPerPlayerCap = entity.maxGamesPerPlayerCap,
                excludedOverPlayerCapGames = entity.excludedOverPlayerCapGames,
                passesQualityGate = entity.passesQualityGate,
                colorBandsEnabled = entity.colorBandsEnabled,
                qualityGateStatus = gateStatus,
                earliestRankSnapshotAt = entity.earliestRankSnapshotAt,
                latestRankSnapshotAt = entity.latestRankSnapshotAt,
                computedAt = entity.computedAt,
                metrics = metrics
            )
        } catch (e: Exception) {
            logger.warn("Failed to deserialize CohortBenchmarkCellEntity {}: {}", entity.id, e.message)
            null
        }
    }

    private fun cleanPatchCandidate(raw: String?): String? =
        raw?.trim()?.takeIf { it.isNotBlank() && it != "latest" && it != "UNKNOWN" && PATCH_REGEX.matches(it) }

    internal fun recordFreshRankedSoloMatchPatch(region: String, patch: String?) {
        val normalizedRegion = region.lowercase().trim()
        val clean = cleanPatchCandidate(patch) ?: return
        val ddPatch = resolveDataDragonLatestPatch()
        if (ddPatch != null && patchComparator.compare(clean, ddPatch) > 0) {
            // Refuse to record a patch ahead of Data Dragon versions.json
            return
        }
        freshRankedSoloMatchPatchByRegion.compute(normalizedRegion) { _, prev ->
            if (prev == null || patchComparator.compare(clean, prev) >= 0) clean else prev
        }
    }

    /**
     * Bounded cached lookup of Riot Data Dragon `versions.json` (e.g. `16.22.1` -> `16.22`).
     * - Cached in process memory and Redis (`cohort:patch:external:ddragon`) for 30 minutes.
     * - Uses a 60-second failure cooldown on network/parse failure.
     * - Safe fallback: returns `null` (or last valid cached patch) on failure without throwing or advancing.
     */
    internal fun resolveDataDragonLatestPatch(allowExternalNetworkLookup: Boolean = true): String? {
        val nowMs = timeProvider.now()
        val localCached = cachedDataDragonPatch
        if (localCached != null && nowMs < cachedDataDragonPatchExpiresAtMs) {
            return localCached
        }
        val redisCached = runCatching {
            redisCacheService.get(EXTERNAL_PATCH_REDIS_KEY, String::class.java)
        }.getOrNull()?.let { cleanPatchCandidate(it) }
        if (redisCached != null) {
            cachedDataDragonPatch = redisCached
            cachedDataDragonPatchExpiresAtMs = nowMs + EXTERNAL_PATCH_CACHE_TTL_MS
            return redisCached
        }
        if (!allowExternalNetworkLookup) {
            return localCached
        }
        if (lastDataDragonLookupFailureAtMs > 0L && nowMs - lastDataDragonLookupFailureAtMs < EXTERNAL_PATCH_FAILURE_COOLDOWN_MS) {
            return localCached
        }
        val fetchedVersions = try {
            riotApiService.fetchDataDragonVersions(maxEntries = 5)
        } catch (e: Exception) {
            logger.debug("External Data Dragon patch lookup failed (safe fallback): {}", e.message)
            emptyList()
        }
        val latestFromDdragon = fetchedVersions
            .asSequence()
            .mapNotNull { extractMajorMinorPatch(it) }
            .mapNotNull { cleanPatchCandidate(it) }
            .firstOrNull()
        return if (latestFromDdragon != null) {
            cachedDataDragonPatch = latestFromDdragon
            cachedDataDragonPatchExpiresAtMs = nowMs + EXTERNAL_PATCH_CACHE_TTL_MS
            lastDataDragonLookupFailureAtMs = 0L
            runCatching {
                redisCacheService.set(EXTERNAL_PATCH_REDIS_KEY, latestFromDdragon, EXTERNAL_PATCH_REDIS_TTL)
            }
            latestFromDdragon
        } else {
            lastDataDragonLookupFailureAtMs = nowMs
            localCached
        }
    }

    /**
     * Single canonical grounded current-patch resolver for [region].
     *
     * Combines:
     * 1. External grounding source: bounded cached Riot Data Dragon `versions.json` (`resolveDataDragonLatestPatch`,
     *    e.g. `16.22.1` -> `16.22`) or the `gameVersion` of freshly fetched Ranked Solo (`420`) matches
     *    (`freshRankedSoloMatchPatchByRegion` / [observedCandidatePatch]).
     *    - Allows advancing to the current patch (e.g. `16.21` -> `16.22`) even before a `16.22` match is stored in Postgres.
     *    - Rejects any internal store or checkpoint candidate ahead of the external source so a stray high value
     *      (e.g. `16.99`) can never stick forever, and refuses any caller-requested patch ahead of (or behind) that source.
     *    - Safe fallback: if the external lookup fails, does not crash and does not advance to an unverified patch.
     * 2. Verified match/cell stores (`cohort_cell_sample_states`, `cohort_benchmark_cells`, and optional bounded Redis
     *    Ranked Solo match probe), which take precedence over unbacked checkpoint `targetPatch` entries during fallback.
     */
    fun resolveGroundedCurrentPatch(
        region: String,
        observedCandidatePatch: String? = null,
        allowLightRedisMatchProbe: Boolean = false,
        allowExternalNetworkLookup: Boolean = true
    ): String? {
        val normalizedRegion = region.lowercase().trim()
        val dataDragonPatch = resolveDataDragonLatestPatch(allowExternalNetworkLookup = allowExternalNetworkLookup)
        val cleanObserved = cleanPatchCandidate(observedCandidatePatch)
        val freshMatchPatch = cleanPatchCandidate(freshRankedSoloMatchPatchByRegion[normalizedRegion]) ?: cleanObserved

        val externalGroundedPatch: String? = when {
            dataDragonPatch != null -> dataDragonPatch
            freshMatchPatch != null -> freshMatchPatch
            else -> null
        }

        val verifiedStoreCandidates = mutableSetOf<String>()
        val checkpointCandidates = mutableSetOf<String>()

        fun addVerifiedCandidate(raw: String?) {
            val clean = cleanPatchCandidate(raw) ?: return
            if (externalGroundedPatch != null && patchComparator.compare(clean, externalGroundedPatch) > 0) {
                // Reject stray high value ahead of external grounded source
                return
            }
            verifiedStoreCandidates.add(clean)
        }

        fun addCheckpointCandidate(raw: String?) {
            val clean = cleanPatchCandidate(raw) ?: return
            if (externalGroundedPatch != null && patchComparator.compare(clean, externalGroundedPatch) > 0) {
                // Reject stray high checkpoint value ahead of external grounded source
                return
            }
            checkpointCandidates.add(clean)
        }

        if (cleanObserved != null) {
            addVerifiedCandidate(cleanObserved)
        }

        inMemoryDurableCellStates.values
            .asSequence()
            .filter { it.region == normalizedRegion && it.samplesByPlayerHash.isNotEmpty() }
            .forEach { addVerifiedCandidate(it.patch) }

        val sampleRepo = cohortCellSampleStateRepository
        if (sampleRepo != null) {
            runCatching {
                sampleRepo.findDistinctPatchesByRegionWithEligibleGames(normalizedRegion)
            }.getOrNull().orEmpty()
                .forEach { addVerifiedCandidate(it) }
        }

        runCatching {
            cohortBenchmarkCellRepository.findDistinctPatchesByRegionWithEligibleGames(normalizedRegion)
        }.getOrNull().orEmpty()
            .forEach { addVerifiedCandidate(it) }

        val cpRepo = cohortCollectorCheckpointRepository
        if (cpRepo != null) {
            runCatching {
                cpRepo.findFirstByRegionAndQueueIdOrderByUpdatedAtDesc(normalizedRegion, SOLO_QUEUE_ID)
            }.getOrNull()?.let { ent ->
                addCheckpointCandidate(ent.targetPatch)
                runCatching {
                    objectMapper.readValue(ent.checkpointJson, CohortCollectorCheckpointDto::class.java)
                }.getOrNull()?.let { addCheckpointCandidate(it.targetPatch) }
            }
        }

        runCatching {
            redisCacheService.get(collectorCheckpointKey(normalizedRegion, null), CohortCollectorCheckpointDto::class.java)
        }.getOrNull()?.let { addCheckpointCandidate(it.targetPatch) }

        if (allowLightRedisMatchProbe && getMemoryHeadroomSnapshot(allowGcHintOnPressure = false).hasHeadroomForLowPriority) {
            val matchKeys = runCatching {
                redisCacheService.scanKeys("match:$normalizedRegion:*", maxKeys = 10)
            }.getOrNull().orEmpty()
            if (matchKeys.isNotEmpty()) {
                val matches = runCatching {
                    redisCacheService.multiGet(matchKeys.take(10), MatchDto::class.java).values.filterNotNull()
                }.getOrNull().orEmpty()
                for (m in matches) {
                    val info = m.info ?: continue
                    if (info.queueId == SOLO_QUEUE_ID) {
                        addVerifiedCandidate(extractMajorMinorPatch(info.gameVersion))
                    }
                }
            }
        }

        val grounded: String? = when {
            externalGroundedPatch != null -> {
                (verifiedStoreCandidates + externalGroundedPatch).maxWithOrNull(patchComparator)
            }
            verifiedStoreCandidates.isNotEmpty() -> {
                // Safe fallback when external lookup is unavailable: use verified match/cell store patches,
                // ignoring unbacked checkpoint targetPatch entries so stray high checkpoint values cannot stick.
                verifiedStoreCandidates.maxWithOrNull(patchComparator)
            }
            checkpointCandidates.isNotEmpty() -> {
                checkpointCandidates.maxWithOrNull(patchComparator)
            }
            else -> {
                cleanPatchCandidate(inMemoryGroundedPatchByRegion[normalizedRegion])
            }
        }

        if (grounded != null) {
            inMemoryGroundedPatchByRegion[normalizedRegion] = grounded
        } else {
            inMemoryGroundedPatchByRegion.remove(normalizedRegion)
        }
        return grounded
    }

    private fun durableCellMapKey(region: String, patch: String, tier: String, role: String): String =
        "${region.lowercase().trim()}:${patch.trim()}:$SOLO_QUEUE_ID:${tier.uppercase().trim()}:${role.uppercase().trim()}"

    internal fun hashIdentifier(raw: String): String {
        val digest = MessageDigest.getInstance("SHA-256").digest(raw.toByteArray(Charsets.UTF_8))
        val sb = StringBuilder(16)
        for (i in 0 until 8) {
            sb.append(String.format("%02x", digest[i]))
        }
        return sb.toString()
    }

    private fun loadDurableCellSampleStatesForPatch(
        region: String,
        patch: String
    ): Map<Pair<String, String>, DurableCellSampleStateDto> {
        val normalizedRegion = region.lowercase().trim()
        val cleanPatch = patch.trim()
        val result = LinkedHashMap<Pair<String, String>, DurableCellSampleStateDto>()

        for ((_, st) in inMemoryDurableCellStates) {
            if (st.region == normalizedRegion && st.patch == cleanPatch && st.queueId == SOLO_QUEUE_ID) {
                result[st.tier.uppercase() to st.role.uppercase()] = st
            }
        }

        val repo = cohortCellSampleStateRepository
        if (repo != null) {
            val entities = runCatching {
                repo.findByRegionAndPatchAndQueueIdOrderByTierAscRoleAsc(normalizedRegion, cleanPatch, SOLO_QUEUE_ID)
            }.getOrNull().orEmpty()
            for (entity in entities) {
                val parsed = runCatching {
                    objectMapper.readValue(entity.samplesJson, DurableCellSampleStateDto::class.java)
                }.getOrNull() ?: continue
                val cellKey = parsed.tier.uppercase() to parsed.role.uppercase()
                val existingInMem = result[cellKey]
                if (existingInMem == null || parsed.updatedAtEpochMilli >= existingInMem.updatedAtEpochMilli) {
                    result[cellKey] = parsed
                    inMemoryDurableCellStates[durableCellMapKey(normalizedRegion, cleanPatch, parsed.tier, parsed.role)] = parsed
                }
            }
        }
        return result
    }

    private fun saveDurableCellSampleState(state: DurableCellSampleStateDto) {
        val normalizedRegion = state.region.lowercase().trim()
        val cleanPatch = state.patch.trim()
        val cleanTier = state.tier.uppercase().trim()
        val cleanRole = state.role.uppercase().trim()
        val mapKey = durableCellMapKey(normalizedRegion, cleanPatch, cleanTier, cleanRole)
        inMemoryDurableCellStates[mapKey] = state

        val repo = cohortCellSampleStateRepository ?: return
        try {
            val distinctPlayersCount = state.samplesByPlayerHash.count { (_, list) -> list.isNotEmpty() }
            val eligibleGamesCount = state.samplesByPlayerHash.values.sumOf { it.size.coerceAtMost(state.maxGamesPerPlayerCap) }
            val passesGate = distinctPlayersCount >= CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE &&
                eligibleGamesCount >= CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE
            val json = objectMapper.writeValueAsString(state)
            val updatedAtInstant = Instant.ofEpochMilli(state.updatedAtEpochMilli.takeIf { it > 0L } ?: timeProvider.now())

            val existing = repo.findByRegionAndPatchAndQueueIdAndTierAndRole(
                region = normalizedRegion,
                patch = cleanPatch,
                queueId = state.queueId,
                tier = cleanTier,
                role = cleanRole
            )
            if (existing != null) {
                existing.distinctPlayers = distinctPlayersCount
                existing.eligibleGames = eligibleGamesCount
                existing.excludedOverPlayerCapGames = state.excludedOverPlayerCapGames
                existing.passesQualityGate = passesGate
                existing.samplesJson = json
                existing.updatedAt = updatedAtInstant
                repo.save(existing)
            } else {
                repo.save(
                    CohortCellSampleStateEntity(
                        region = normalizedRegion,
                        patch = cleanPatch,
                        queueId = state.queueId,
                        tier = cleanTier,
                        role = cleanRole,
                        distinctPlayers = distinctPlayersCount,
                        eligibleGames = eligibleGamesCount,
                        excludedOverPlayerCapGames = state.excludedOverPlayerCapGames,
                        passesQualityGate = passesGate,
                        samplesJson = json,
                        updatedAt = updatedAtInstant
                    )
                )
            }
            durableSampleStateDbWriteCount.incrementAndGet()
        } catch (e: Exception) {
            logger.warn("Failed to persist durable cell sample state in Postgres for {} {} {} {}: {}", normalizedRegion, cleanPatch, cleanTier, cleanRole, e.message)
        }
    }

    private fun extractParticipantSampleFromMatch(
        matchId: String,
        puuid: String,
        tier: String,
        role: String,
        gameCreation: Long,
        rankSnapshotAt: Instant,
        participant: ParticipantDto,
        durationSeconds: Long,
        durationMinutes: Double,
        teamKillsByTeamId: Map<Int, Int>
    ): ParticipantSample {
        var lazyFrameAt10m: TimelineFrameDto? = null
        var lazyTimeline: MatchTimelineDto? = null
        val normalizedRegionFromMatch = matchId.substringBefore("_").lowercase().trim()
        val needsTimelineFallback =
            participant.challenges?.laneMinionsFirst10Minutes == null ||
                participant.challenges.jungleCsBefore10Minutes == null
        if (needsTimelineFallback && normalizedRegionFromMatch.isNotBlank()) {
            val tKey = "timeline:$normalizedRegionFromMatch:$matchId"
            lazyTimeline = runCatching { redisCacheService.get(tKey, MatchTimelineDto::class.java) }.getOrNull()
            lazyFrameAt10m = findFrameAt10Minutes(lazyTimeline)
        }
        val participantFrame10m = if (lazyFrameAt10m != null) {
            findParticipantFrame(lazyFrameAt10m, participant, lazyTimeline)
        } else {
            null
        }

        val laneCs10 = participant.challenges?.laneMinionsFirst10Minutes?.toDouble()
            ?: participantFrame10m?.minionsKilled?.toDouble()

        val laneOnlyCsPerMin = participant.totalMinionsKilled?.let {
            if (durationMinutes > 0.0) it.toDouble() / durationMinutes else null
        }

        val totalCsPerMinWithCamps = if (
            participant.totalMinionsKilled != null &&
            participant.neutralMinionsKilled != null &&
            durationMinutes > 0.0
        ) {
            (participant.totalMinionsKilled + participant.neutralMinionsKilled).toDouble() / durationMinutes
        } else {
            null
        }

        val timelineTotalCs10WithCamps = if (
            participantFrame10m?.minionsKilled != null &&
            participantFrame10m.jungleMinionsKilled != null
        ) {
            (participantFrame10m.minionsKilled + participantFrame10m.jungleMinionsKilled).toDouble()
        } else if (
            participant.challenges?.laneMinionsFirst10Minutes != null &&
            participant.challenges.jungleCsBefore10Minutes != null
        ) {
            participant.challenges.laneMinionsFirst10Minutes.toDouble() +
                participant.challenges.jungleCsBefore10Minutes.toDouble()
        } else {
            null
        }

        val goldPerMin = participant.challenges?.goldPerMinute?.toDouble()
            ?: participant.goldEarned?.let { if (durationMinutes > 0.0) it.toDouble() / durationMinutes else null }

        val damagePerMin = participant.challenges?.damagePerMinute?.toDouble()
            ?: participant.totalDamageDealtToChampions?.let {
                if (durationMinutes > 0.0) it.toDouble() / durationMinutes else null
            }

        val visionScorePerMin = participant.challenges?.visionScorePerMinute?.toDouble()
            ?: participant.visionScore?.let {
                if (durationMinutes > 0.0) it.toDouble() / durationMinutes else null
            }

        val kp = participant.challenges?.killParticipation?.toDouble() ?: run {
            val teamKills = teamKillsByTeamId[participant.teamId ?: 0] ?: 0
            if (teamKills > 0 && participant.kills != null && participant.assists != null) {
                ((participant.kills + participant.assists).toDouble() / teamKills.toDouble()).coerceIn(0.0, 1.0)
            } else {
                null
            }
        }

        val deathsPerGame = participant.deaths?.toDouble()
        val timeSpentDeadShare = participant.totalTimeSpentDead?.let { deadSec ->
            if (durationSeconds > 0L) (deadSec.toDouble() / durationSeconds.toDouble()).coerceIn(0.0, 1.0) else null
        }

        return ParticipantSample(
            matchId = matchId,
            puuid = puuid,
            tier = tier,
            role = role,
            gameCreation = gameCreation,
            rankSnapshotAt = rankSnapshotAt,
            laneCsAt10 = laneCs10,
            laneOnlyCsPerMin = laneOnlyCsPerMin,
            totalCsPerMinWithCamps = totalCsPerMinWithCamps,
            timelineTotalCsAt10WithCamps = timelineTotalCs10WithCamps,
            goldPerMin = goldPerMin,
            damagePerMin = damagePerMin,
            visionScorePerMin = visionScorePerMin,
            killParticipation = kp,
            deathsPerGame = deathsPerGame,
            timeSpentDeadShare = timeSpentDeadShare
        )
    }

    private fun foldParticipantSamplesIntoDurableState(
        state: DurableCellSampleStateDto,
        samples: List<ParticipantSample>,
        effectiveCap: Int,
        nowEpochMilli: Long
    ): DurableCellSampleStateDto {
        if (samples.isEmpty()) return state
        val normalizedRegion = state.region.lowercase().trim()
        val mutableByPlayer = LinkedHashMap<String, MutableList<DeidentifiedMetricSampleDto>>()
        for ((pHash, list) in state.samplesByPlayerHash) {
            mutableByPlayer[pHash] = list.toMutableList()
        }
        val seenMatches = LinkedHashSet<String>(state.seenMatchIdHashes)
        var excludedOverCap = state.excludedOverPlayerCapGames
        var changed = false

        val sortedIncoming = samples.sortedWith(
            compareByDescending<ParticipantSample> { it.gameCreation }.thenByDescending { it.matchId }
        )

        for (s in sortedIncoming) {
            val pHash = hashIdentifier("player:$normalizedRegion:${s.puuid}")
            val mHash = hashIdentifier("match:$normalizedRegion:${s.matchId}")
            val existingPlayerSamples = mutableByPlayer[pHash]
            if (existingPlayerSamples != null && existingPlayerSamples.any { it.matchIdHash == mHash }) {
                // Already recorded this (matchId, player) in this cell -> deduplicate!
                continue
            }
            // Also if this player already has effectiveCap games and this match was already seen in this cell for this player
            val dedupeToken = "$mHash:$pHash"
            if (dedupeToken in seenMatches) {
                continue
            }
            // Cap distinct players per cell at MAX_PLAYERS_PER_DURABLE_CELL_STATE (250 = 5x the 50-player quality gate,
            // <= 2,500 games/cell) to bound samples_json payload (~820 KB max) and 512 MB container heap.
            // Existing players among the 250 continue to refresh their 10 newest games.
            if (existingPlayerSamples == null && mutableByPlayer.size >= MAX_PLAYERS_PER_DURABLE_CELL_STATE) {
                continue
            }

            if (seenMatches.size < MAX_SEEN_MATCH_HASHES_PER_CELL) {
                seenMatches.add(dedupeToken)
            }
            val playerList = mutableByPlayer.getOrPut(pHash) { mutableListOf() }
            playerList.add(
                DeidentifiedMetricSampleDto(
                    matchIdHash = mHash,
                    playerHash = pHash,
                    gameCreation = s.gameCreation,
                    rankSnapshotEpochMilli = s.rankSnapshotAt.toEpochMilli(),
                    laneCsAt10 = s.laneCsAt10,
                    laneOnlyCsPerMin = s.laneOnlyCsPerMin,
                    totalCsPerMinWithCamps = s.totalCsPerMinWithCamps,
                    timelineTotalCsAt10WithCamps = s.timelineTotalCsAt10WithCamps,
                    goldPerMin = s.goldPerMin,
                    damagePerMin = s.damagePerMin,
                    visionScorePerMin = s.visionScorePerMin,
                    killParticipation = s.killParticipation,
                    deathsPerGame = s.deathsPerGame,
                    timeSpentDeadShare = s.timeSpentDeadShare
                )
            )
            playerList.sortWith(
                compareByDescending<DeidentifiedMetricSampleDto> { it.gameCreation }.thenByDescending { it.matchIdHash }
            )
            if (playerList.size > effectiveCap) {
                val droppedCount = playerList.size - effectiveCap
                while (playerList.size > effectiveCap) {
                    playerList.removeAt(playerList.lastIndex)
                }
                excludedOverCap += droppedCount
            }
            changed = true
        }

        if (!changed) return state
        return state.copy(
            maxGamesPerPlayerCap = effectiveCap,
            excludedOverPlayerCapGames = excludedOverCap,
            seenMatchIdHashes = seenMatches,
            samplesByPlayerHash = mutableByPlayer.mapValues { it.value.toList() },
            updatedAtEpochMilli = nowEpochMilli
        )
    }

    private fun buildCellDtoFromDurableState(
        state: DurableCellSampleStateDto,
        patchSelectionSource: String,
        computedAt: Instant
    ): CohortBenchmarkCellDto {
        val retainedSamples = mutableListOf<ParticipantSample>()
        for ((pHash, list) in state.samplesByPlayerHash) {
            for (s in list.take(state.maxGamesPerPlayerCap)) {
                retainedSamples.add(
                    ParticipantSample(
                        matchId = s.matchIdHash,
                        puuid = pHash,
                        tier = state.tier,
                        role = state.role,
                        gameCreation = s.gameCreation,
                        rankSnapshotAt = Instant.ofEpochMilli(s.rankSnapshotEpochMilli.takeIf { it > 0L } ?: computedAt.toEpochMilli()),
                        laneCsAt10 = s.laneCsAt10,
                        laneOnlyCsPerMin = s.laneOnlyCsPerMin,
                        totalCsPerMinWithCamps = s.totalCsPerMinWithCamps,
                        timelineTotalCsAt10WithCamps = s.timelineTotalCsAt10WithCamps,
                        goldPerMin = s.goldPerMin,
                        damagePerMin = s.damagePerMin,
                        visionScorePerMin = s.visionScorePerMin,
                        killParticipation = s.killParticipation,
                        deathsPerGame = s.deathsPerGame,
                        timeSpentDeadShare = s.timeSpentDeadShare
                    )
                )
            }
        }
        val distinctPlayersCount = state.samplesByPlayerHash.count { (_, list) -> list.isNotEmpty() }
        val eligibleGamesCount = retainedSamples.size
        val passesGate = distinctPlayersCount >= CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE &&
            eligibleGamesCount >= CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE
        val gateStatus = if (passesGate) {
            "READY_FOR_COLOR_BANDS"
        } else {
            "INSUFFICIENT_SAMPLE (players=$distinctPlayersCount/${CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE}, games=$eligibleGamesCount/${CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE})"
        }
        val earliestSnapshot = retainedSamples.minOfOrNull { it.rankSnapshotAt }
        val latestSnapshot = retainedSamples.maxOfOrNull { it.rankSnapshotAt }
        val roleLaneCeiling = theoreticalLaneMinionSupplyAt10(state.patch, state.role)
        val metricsBundle = buildMetricsBundleFromSamples(
            samples = retainedSamples,
            roleLaneCeiling = roleLaneCeiling
        )

        return CohortBenchmarkCellDto(
            region = state.region,
            patch = state.patch,
            patchSelectionSource = patchSelectionSource,
            queueId = state.queueId,
            tier = state.tier,
            role = state.role,
            distinctPlayers = distinctPlayersCount,
            eligibleGames = eligibleGamesCount,
            maxGamesPerPlayerCap = state.maxGamesPerPlayerCap,
            excludedOverPlayerCapGames = state.excludedOverPlayerCapGames,
            passesQualityGate = passesGate,
            colorBandsEnabled = passesGate,
            qualityGateStatus = gateStatus,
            earliestRankSnapshotAt = earliestSnapshot,
            latestRankSnapshotAt = latestSnapshot,
            computedAt = computedAt,
            metrics = metricsBundle
        )
    }

    private fun buildMetricsBundleFromSamples(
        samples: List<ParticipantSample>,
        roleLaneCeiling: Int
    ): CohortMetricsBundleDto {
        return CohortMetricsBundleDto(
            laneCsAt10 = buildDistribution(
                metricKey = "laneCsAt10",
                unit = "lane_cs",
                includesJungleCamps = false,
                theoreticalSupplyCeiling = roleLaneCeiling,
                samples = samples,
                extractor = { it.laneCsAt10 }
            ),
            laneOnlyCsPerMin = buildDistribution(
                metricKey = "laneOnlyCsPerMin",
                unit = "lane_cs_per_min",
                includesJungleCamps = false,
                theoreticalSupplyCeiling = null,
                samples = samples,
                extractor = { it.laneOnlyCsPerMin }
            ),
            totalCsPerMinWithCamps = buildDistribution(
                metricKey = "totalCsPerMinWithCamps",
                unit = "total_cs_per_min",
                includesJungleCamps = true,
                theoreticalSupplyCeiling = null,
                samples = samples,
                extractor = { it.totalCsPerMinWithCamps }
            ),
            timelineTotalCsAt10WithCamps = buildDistribution(
                metricKey = "timelineTotalCsAt10WithCamps",
                unit = "total_cs",
                includesJungleCamps = true,
                theoreticalSupplyCeiling = null,
                samples = samples,
                extractor = { it.timelineTotalCsAt10WithCamps }
            ),
            goldPerMin = buildDistribution(
                metricKey = "goldPerMin",
                unit = "gold_per_min",
                includesJungleCamps = false,
                theoreticalSupplyCeiling = null,
                samples = samples,
                extractor = { it.goldPerMin }
            ),
            damagePerMin = buildDistribution(
                metricKey = "damagePerMin",
                unit = "damage_per_min",
                includesJungleCamps = false,
                theoreticalSupplyCeiling = null,
                samples = samples,
                extractor = { it.damagePerMin }
            ),
            visionScorePerMin = buildDistribution(
                metricKey = "visionScorePerMin",
                unit = "vision_score_per_min",
                includesJungleCamps = false,
                theoreticalSupplyCeiling = null,
                samples = samples,
                extractor = { it.visionScorePerMin }
            ),
            killParticipation = buildDistribution(
                metricKey = "killParticipation",
                unit = "ratio_0_to_1",
                includesJungleCamps = false,
                theoreticalSupplyCeiling = null,
                samples = samples,
                extractor = { it.killParticipation }
            ),
            deathsPerGame = buildDistribution(
                metricKey = "deathsPerGame",
                unit = "deaths",
                includesJungleCamps = false,
                theoreticalSupplyCeiling = null,
                samples = samples,
                extractor = { it.deathsPerGame }
            ),
            timeSpentDeadShare = buildDistribution(
                metricKey = "timeSpentDeadShare",
                unit = "ratio_0_to_1",
                includesJungleCamps = false,
                theoreticalSupplyCeiling = null,
                samples = samples,
                extractor = { it.timeSpentDeadShare }
            )
        )
    }

    private fun buildDistribution(
        metricKey: String,
        unit: String,
        includesJungleCamps: Boolean,
        theoreticalSupplyCeiling: Int?,
        samples: List<ParticipantSample>,
        extractor: (ParticipantSample) -> Double?
    ): CohortPercentileDistributionDto {
        val pairs = samples.mapNotNull { sample ->
            val v = extractor(sample)
            if (v != null && v.isFinite()) sample.puuid to v else null
        }
        if (pairs.isEmpty()) {
            return CohortPercentileDistributionDto(
                metricKey = metricKey,
                unit = unit,
                includesJungleCamps = includesJungleCamps,
                theoreticalSupplyCeiling = theoreticalSupplyCeiling,
                sampleGames = 0,
                distinctPlayers = 0,
                p25 = null,
                median = null,
                p75 = null,
                iqr = null
            )
        }

        val sortedValues = pairs.map { it.second }.sorted()
        val distinctPlayers = pairs.map { it.first }.toSet().size
        val rawP25 = quantile(sortedValues, 0.25)
        val rawMedian = quantile(sortedValues, 0.50)
        val rawP75 = quantile(sortedValues, 0.75)

        return CohortPercentileDistributionDto(
            metricKey = metricKey,
            unit = unit,
            includesJungleCamps = includesJungleCamps,
            theoreticalSupplyCeiling = theoreticalSupplyCeiling,
            sampleGames = sortedValues.size,
            distinctPlayers = distinctPlayers,
            p25 = round2(rawP25),
            median = round2(rawMedian),
            p75 = round2(rawP75),
            iqr = round2(rawP75 - rawP25)
        )
    }

    internal fun quantile(sortedValues: List<Double>, p: Double): Double {
        require(sortedValues.isNotEmpty()) { "sortedValues must not be empty" }
        if (sortedValues.size == 1) return sortedValues.first()
        val clampedP = p.coerceIn(0.0, 1.0)
        val pos = clampedP * (sortedValues.size - 1)
        val lower = floor(pos).toInt()
        val upper = ceil(pos).toInt()
        val weight = pos - lower
        return sortedValues[lower] * (1.0 - weight) + sortedValues[upper] * weight
    }

    private fun round2(value: Double): Double = (value * 100.0).roundToLong() / 100.0

    internal fun extractMajorMinorPatch(gameVersion: String?): String? {
        if (gameVersion.isNullOrBlank()) return null
        val parts = gameVersion.trim().split(".")
        if (parts.size < 2) return null
        val major = parts[0].toIntOrNull() ?: return null
        val minor = parts[1].toIntOrNull() ?: return null
        return "$major.$minor"
    }

    /**
     * Per-role theoretical lane-minion supply in the first 10:00 of Summoner's Rift:
     * - TOP and BOTTOM sidelanes have a longer lane travel path: 114 lane minions arrive by 10:00.
     * - MIDDLE lane (shorter path): 120 lane minions on Season 2026 / Patch 16.1+ (or 26.1+), 114 pre-16.1.
     */
    internal fun theoreticalLaneMinionSupplyAt10(patch: String?, role: String = "MIDDLE"): Int {
        val normalizedRole = role.uppercase().trim()
        if (normalizedRole == "TOP" || normalizedRole == "BOTTOM") {
            return 114
        }
        val major = patch?.substringBefore(".")?.toIntOrNull() ?: 16
        return if (major >= 16) 120 else 114
    }

    private fun resolveNormalizedRole(participant: ParticipantDto): String {
        val raw = participant.teamPosition?.takeIf { it.isNotBlank() }
            ?: participant.individualPosition?.takeIf { it.isNotBlank() }
            ?: ""
        return raw.uppercase().trim()
    }

    private fun findFrameAt10Minutes(timeline: MatchTimelineDto?): TimelineFrameDto? {
        val frames = timeline?.info?.frames ?: return null
        return frames.filter { frame ->
            val ts = frame.timestamp ?: return@filter false
            ts in 570_000L..630_000L
        }.minByOrNull { frame ->
            kotlin.math.abs((frame.timestamp ?: 0L) - 600_000L)
        }
    }

    private fun findParticipantFrame(
        frame: TimelineFrameDto?,
        participant: ParticipantDto,
        timeline: MatchTimelineDto?
    ): ParticipantFrameDto? {
        if (frame == null) return null
        val participantFrames = frame.participantFrames ?: return null
        val pid = participant.participantId
            ?: timeline?.info?.participants?.find { it.puuid == participant.puuid }?.participantId
            ?: return null
        return participantFrames[pid.toString()]
            ?: participantFrames.values.find { it.participantId == pid }
    }

    private fun benchmarkCacheKey(region: String, patch: String): String =
        "cohort:benchmarks:${region.lowercase()}:$patch"

    private fun reportCacheKey(region: String, patch: String?): String =
        "cohort:report:${region.lowercase()}:${patch ?: "latest"}"

    private fun recomputeGuardLockKey(region: String, patch: String?): String =
        "lock:cohort:report:${region.lowercase()}:${patch ?: "latest"}"

    private fun buildEmptyGuardedReport(
        region: String,
        now: Instant,
        reportSource: String,
        note: String
    ): CohortExtractionReportDto {
        return CohortExtractionReportDto(
            reportSource = reportSource,
            inventory = CohortCacheInventoryDto(
                region = region,
                scannedAt = now,
                scanKeyCapPerNamespace = MAX_SCAN_KEYS_PER_NAMESPACE,
                maxRankSnapshotAgeHours = MAX_RANK_SNAPSHOT_AGE.toHours(),
                maxMatchAgeHours = MAX_MATCH_AGE.toHours(),
                maxMatchToSnapshotSkewHours = MAX_MATCH_TO_SNAPSHOT_SKEW.toHours(),
                cachedProfileCount = 0,
                profilesWithSoloQueueRankSnapshot = 0,
                cachedChallengerLeaderboardPlayers = 0,
                totalDistinctRankedPlayersInCache = 0,
                ranksByTier = emptyMap(),
                cachedMatchCount = 0,
                cachedTimelineCount = 0,
                matchesByPatch = emptyMap(),
                latestCachedPatch = null,
                selectedTargetPatch = null,
                patchSelectionSource = reportSource,
                soloQueue420MatchesOnTargetPatch = 0,
                excludedNonSoloQueueMatches = 0,
                excludedMissingGameVersionMatches = 0,
                excludedOtherPatchMatches = 0,
                excludedShortOrRemakeMatches = 0,
                topMidBotParticipantCandidates = 0,
                excludedOtherRoleParticipants = 0,
                participantsWithRankSnapshot = 0,
                participantsWithoutRankSnapshot = 0,
                deduplicatedParticipantEntries = 0,
                excludedOverPlayerCapSamples = 0,
                eligibleCohortSamples = 0,
                distinctEligibleCohortPlayers = 0,
                cellsTotal = 0,
                cellsPassingQualityGate = 0
            ),
            rateLimitVerification = riotApiRateLimiter.getVerificationSnapshot(
                region = region,
                networkCollectionEnabled = networkCollectionEnabled
            ),
            cells = emptyList(),
            methodologyNotes = listOf(note)
        )
    }

    private fun tierIndex(tier: String): Int {
        val idx = TIER_ORDER.indexOf(tier.uppercase())
        return if (idx >= 0) idx else TIER_ORDER.size
    }

    private fun roleIndex(role: String): Int = when (role.uppercase()) {
        "TOP" -> 0
        "MIDDLE" -> 1
        "BOTTOM" -> 2
        else -> 99
    }

    private val patchComparator = Comparator<String> { a, b ->
        val aParts = a.split(".").map { it.toIntOrNull() ?: 0 }
        val bParts = b.split(".").map { it.toIntOrNull() ?: 0 }
        val majorCmp = (aParts.getOrElse(0) { 0 }).compareTo(bParts.getOrElse(0) { 0 })
        if (majorCmp != 0) majorCmp else (aParts.getOrElse(1) { 0 }).compareTo(bParts.getOrElse(1) { 0 })
    }

    /**
     * Operator read-only aggregate coverage report separating:
     * 1. Broad searchable player identity index counts (`indexed_players`),
     * 2. Durable current-year Ranked Solo (`queueId = 420`) history completeness for viewed players (`player_season_stats`),
     * 3. Current-patch cohort benchmark cell quality (`cohort_benchmark_cells`).
     *
     * Executes scalar SQL aggregates only (`O(rows)` DB scan, zero candidate list materialization,
     * zero Riot API calls, zero Redis SCANs).
     */
    fun getDiscoveryAndSeasonCoverageSummary(
        region: String,
        seasonYear: Int? = null
    ): CohortDiscoveryAndSeasonCoverageDto {
        val normalizedRegion = region.lowercase().trim()
        val nowInstant = Instant.ofEpochMilli(timeProvider.now())
        val effectiveSeasonYear = seasonYear
            ?: nowInstant.atZone(java.time.ZoneOffset.UTC).year

        val identityRepo = indexedPlayerRepository
            ?: throw IllegalStateException("IndexedPlayerRepository is not wired; cannot compute discovery coverage summary")
        val seasonStatsRepo = playerSeasonStatsRepository
            ?: throw IllegalStateException("PlayerSeasonStatsRepository is not wired; cannot compute season history completeness summary")

        val regionCounts = identityRepo.countPlayersGroupedByRegion().mapNotNull { row ->
            val reg = (row.getOrNull(0) as? String)?.lowercase()?.trim()?.takeIf { it.isNotBlank() } ?: return@mapNotNull null
            val cnt = (row.getOrNull(1) as? Number)?.toLong() ?: 0L
            val latestSeen = when (val rawSeen = row.getOrNull(2)) {
                is Instant -> rawSeen
                is Number -> rawSeen.toLong().takeIf { it > 0L }?.let { Instant.ofEpochMilli(it) }
                else -> null
            }
            RegionIndexedPlayerCountDto(
                region = reg,
                indexedPlayerCount = cnt,
                latestSeenAt = latestSeen
            )
        }

        val totalIndexedGlobal = regionCounts.sumOf { it.indexedPlayerCount }
        val targetIndexedCount = regionCounts.firstOrNull { it.region == normalizedRegion }?.indexedPlayerCount ?: 0L

        val seasonByRegion = seasonStatsRepo.summarizeByRegionForSeasonYear(
            seasonYear = effectiveSeasonYear,
            queueId = SOLO_QUEUE_ID,
            currentSchemaVersion = DurablePlayerSeasonStatsDto.CURRENT_SCHEMA_VERSION
        ).mapNotNull { row ->
            val reg = (row.getOrNull(0) as? String)?.lowercase()?.trim()?.takeIf { it.isNotBlank() } ?: return@mapNotNull null
            val tracked = (row.getOrNull(1) as? Number)?.toLong() ?: 0L
            val complete = (row.getOrNull(2) as? Number)?.toLong() ?: 0L
            val partial = (row.getOrNull(3) as? Number)?.toLong() ?: 0L
            val capped = (row.getOrNull(4) as? Number)?.toLong() ?: 0L
            val staleSchema = (row.getOrNull(5) as? Number)?.toLong() ?: 0L
            val foldedGames = (row.getOrNull(6) as? Number)?.toLong() ?: 0L
            val pendingGames = (row.getOrNull(7) as? Number)?.toLong() ?: 0L
            val maxUpdated = row.getOrNull(8) as? Instant
            RegionSeasonStatsCompletenessDto(
                region = reg,
                seasonYear = effectiveSeasonYear,
                queueId = SOLO_QUEUE_ID,
                currentSchemaVersion = DurablePlayerSeasonStatsDto.CURRENT_SCHEMA_VERSION,
                maxTrackedMatchIdsCapPerPlayer = DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS,
                trackedViewedPlayers = tracked,
                completeHistoryPlayers = complete,
                partialHistoryPlayers = partial,
                cappedHistoryPlayers = capped,
                staleSchemaVersionPlayers = staleSchema,
                totalFoldedSeasonGames = foldedGames,
                totalPendingGapGames = pendingGames,
                latestUpdatedAt = maxUpdated
            )
        }

        val targetSeasonStats = seasonByRegion.firstOrNull { it.region == normalizedRegion }
            ?: RegionSeasonStatsCompletenessDto(
                region = normalizedRegion,
                seasonYear = effectiveSeasonYear,
                queueId = SOLO_QUEUE_ID,
                currentSchemaVersion = DurablePlayerSeasonStatsDto.CURRENT_SCHEMA_VERSION,
                maxTrackedMatchIdsCapPerPlayer = DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS
            )

        val cellSummaryRows = if (normalizedRegion in ALLOWED_REGIONS) {
            cohortBenchmarkCellRepository.summarizeCellCountsByPatchForRegion(
                region = normalizedRegion,
                queueId = SOLO_QUEUE_ID
            )
        } else {
            emptyList()
        }
        val cellCountsByPatch = LinkedHashMap<String, Pair<Int, Int>>()
        for (row in cellSummaryRows) {
            val rawPatch = (row.getOrNull(0) as? String)?.let { cleanPatchCandidate(it) } ?: continue
            val totalCells = (row.getOrNull(1) as? Number)?.toInt() ?: 0
            val passingCells = (row.getOrNull(2) as? Number)?.toInt() ?: 0
            cellCountsByPatch[rawPatch] = totalCells to passingCells
        }
        val sampleStatePatches = if (normalizedRegion in ALLOWED_REGIONS && cohortCellSampleStateRepository != null) {
            cohortCellSampleStateRepository.findDistinctPatchesByRegionWithEligibleGames(normalizedRegion)
                .mapNotNull { cleanPatchCandidate(it) }
        } else {
            emptyList()
        }
        val targetPatch = (cellCountsByPatch.keys + sampleStatePatches).maxWithOrNull(patchComparator)
            ?: resolveGroundedCurrentPatch(
                normalizedRegion,
                allowLightRedisMatchProbe = false,
                allowExternalNetworkLookup = false
            )
        val (persistedCellsCount, cellsPassingQualityGate) = if (targetPatch != null) {
            cellCountsByPatch[targetPatch] ?: (0 to 0)
        } else {
            0 to 0
        }

        return CohortDiscoveryAndSeasonCoverageDto(
            region = normalizedRegion,
            measuredAt = nowInstant,
            identityIndexCoverage = IdentityIndexCoverageSummaryDto(
                totalIndexedPlayersGlobal = totalIndexedGlobal,
                targetRegionIndexedPlayers = targetIndexedCount,
                byRegion = regionCounts
            ),
            seasonHistoryCompleteness = SeasonHistoryCompletenessSummaryDto(
                seasonYear = effectiveSeasonYear,
                queueId = SOLO_QUEUE_ID,
                targetRegionStats = targetSeasonStats,
                byRegion = seasonByRegion
            ),
            benchmarkQualitySummary = BenchmarkQualitySummaryDto(
                region = normalizedRegion,
                targetPatch = targetPatch,
                persistedCellsCount = persistedCellsCount,
                cellsPassingQualityGate = cellsPassingQualityGate,
                targetCellsCount = 30
            ),
            memoryHeadroom = getMemoryHeadroomSnapshot(allowGcHintOnPressure = false)
        )
    }
}

