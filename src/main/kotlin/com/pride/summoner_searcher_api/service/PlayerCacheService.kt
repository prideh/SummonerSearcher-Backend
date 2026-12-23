package com.pride.summoner_searcher_api.service

import com.pride.summoner_searcher_api.exception.ProfileRefreshCapacityException
import com.pride.summoner_searcher_api.dto.DeathCostStatsDto
import com.pride.summoner_searcher_api.dto.ImprovementStatsBreakdownDto
import com.pride.summoner_searcher_api.dto.ImprovementStatsDto
import com.pride.summoner_searcher_api.dto.MatchDto
import com.pride.summoner_searcher_api.dto.ObjectiveTypeSummaryDto
import com.pride.summoner_searcher_api.dto.SummonerProfileDto
import com.pride.summoner_searcher_api.dto.TeamObjectivesStatsDto
import com.pride.summoner_searcher_api.repository.indexParticipantsFromMatchesBounded
import com.pride.summoner_searcher_api.repository.upsertPlayerIfNewer
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import java.time.Duration
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

/**
 * A service for managing the caching of player profiles.
 * This service acts as an intelligent layer between the frontend request and the Riot API,
 * using Redis to store and retrieve player data to minimize API calls.
 */
@Service
class PlayerCacheService(
    private val redisCacheService: RedisCacheService,
    private val riotApiService: RiotApiService,
    private val indexedPlayerRepository: com.pride.summoner_searcher_api.repository.IndexedPlayerRepository,
    private val timeProvider: TimeProvider = SystemTimeProvider(),
    @org.springframework.beans.factory.annotation.Value("\${player.cache.lock-poll-interval-ms:250}")
    private val lockPollIntervalMs: Long = LOCK_POLL_INTERVAL_MS,
    @org.springframework.beans.factory.annotation.Value("\${player.cache.lock-max-poll-attempts:240}")
    private val lockMaxPollAttempts: Int = LOCK_MAX_POLL_ATTEMPTS,
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private val playerSeasonStatsRepository: com.pride.summoner_searcher_api.repository.PlayerSeasonStatsRepository? = null,
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private val transactionTemplate: org.springframework.transaction.support.TransactionTemplate? = null,
    private val objectMapper: com.fasterxml.jackson.databind.ObjectMapper = com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules(),
    private val memoryStatsProvider: MemoryStatsProvider = SystemMemoryStatsProvider(),
    @org.springframework.beans.factory.annotation.Value("\${cohort.collector.container-memory-limit-bytes:536870912}")
    private val configuredContainerLimitBytes: Long = 536_870_912L,
    @org.springframework.beans.factory.annotation.Value("\${cohort.collector.max-memory-utilization-ratio:0.78}")
    private val maxMemoryUtilizationRatio: Double = 0.78,
    @org.springframework.beans.factory.annotation.Value("\${cohort.collector.min-free-memory-bytes:67108864}")
    private val minFreeMemoryBytes: Long = 67_108_864L,
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private val timelineService: TimelineService? = null,
    @org.springframework.beans.factory.annotation.Value("\${cache.legacy-role-quest-backfill-enabled:false}")
    private val legacyRoleQuestBackfillEnabled: Boolean = false,
    private val refreshMemoryGuard: RefreshMemoryGuard = RefreshMemoryGuard(memoryStatsProvider),
    /** Global cap on concurrently running background (LOW: stale-hit, season backfill follow-up) refreshes. */
    @org.springframework.beans.factory.annotation.Value("\${profile.refresh.max-concurrent-background:2}")
    private val maxConcurrentBackgroundRefreshes: Int = 2,
    /** Global cap on concurrently running user-triggered (HIGH: cold load, explicit refresh) refreshes. */
    @org.springframework.beans.factory.annotation.Value("\${profile.refresh.max-concurrent-user:3}")
    private val maxConcurrentUserRefreshes: Int = 3,
    /** User-triggered refreshes allowed to wait for a permit; beyond this they are rejected with 503 immediately. */
    @org.springframework.beans.factory.annotation.Value("\${profile.refresh.max-queued-user:12}")
    private val maxQueuedUserRefreshes: Int = 12,
    /** Longest a queued user-triggered refresh waits for a permit before it is rejected with 503. */
    @org.springframework.beans.factory.annotation.Value("\${profile.refresh.user-queue-wait-ms:20000}")
    private val userRefreshQueueWaitMs: Long = 20_000L,
    /** Match IDs decoded/fetched per chunk; bounds the MatchDto working set of one refresh. */
    @org.springframework.beans.factory.annotation.Value("\${profile.refresh.chunk-size:20}")
    private val refreshChunkSize: Int = 20,
    /** Concurrent Match-V5 fetches within one refresh. */
    @org.springframework.beans.factory.annotation.Value("\${profile.refresh.match-fetch-concurrency:4}")
    private val matchFetchConcurrencyPerRefresh: Int = 4
) {

    private val logger = LoggerFactory.getLogger(javaClass)
    private val timelineAnalysisService = TimelineAnalysisService()
    private val inFlightMutex = Mutex()
    private val inFlightRefreshes = ConcurrentHashMap<String, InFlightRefreshEntry>()
    private val bgRefreshCooldownLock = Any()
    private val lastBackgroundRefreshAtMs = LinkedHashMap<String, Long>()
    private val riotIdIndexLock = Any()
    private val riotIdToPuuidIndex = LinkedHashMap<String, RiotIdMappingEntry>()
    private val verifiedRedisOnlyLock = Any()
    private val verifiedCompleteRedisOnlySeasons = LinkedHashMap<String, VerifiedRedisSeasonMarker>()
    private val backgroundRefreshScope = CoroutineScope(SupervisorJob() + Dispatchers.IO.limitedParallelism(16))

    // Global refresh budget. limitedParallelism(16) above only bounds threads; suspended refreshes (each retaining
    // its own match working set) were otherwise unbounded. Every refresh leader holds exactly one of these permits.
    init {
        require(maxConcurrentBackgroundRefreshes >= 1) { "profile.refresh.max-concurrent-background must be >= 1" }
        require(maxConcurrentUserRefreshes >= 1) { "profile.refresh.max-concurrent-user must be >= 1" }
        require(maxQueuedUserRefreshes >= 0) { "profile.refresh.max-queued-user must be >= 0" }
        require(userRefreshQueueWaitMs >= 1L) { "profile.refresh.user-queue-wait-ms must be >= 1" }
        require(refreshChunkSize >= 1) { "profile.refresh.chunk-size must be >= 1" }
        require(matchFetchConcurrencyPerRefresh >= 1) { "profile.refresh.match-fetch-concurrency must be >= 1" }
    }
    private val backgroundRefreshPermits = kotlinx.coroutines.sync.Semaphore(maxConcurrentBackgroundRefreshes)
    private val userRefreshPermits = kotlinx.coroutines.sync.Semaphore(maxConcurrentUserRefreshes)
    private val queuedUserRefreshes = java.util.concurrent.atomic.AtomicInteger(0)
    private val backgroundRefreshesSkippedForBudget = java.util.concurrent.atomic.AtomicLong(0L)
    private val backgroundRefreshesSkippedForMemory = java.util.concurrent.atomic.AtomicLong(0L)
    private val userRefreshesRejected = java.util.concurrent.atomic.AtomicLong(0L)

    // Global & per-match concurrency/cooldown guards for opt-in legacy MatchDto Role Quest backfill
    private val legacyBackfillMutex = Mutex()
    private val inFlightLegacyMatchBackfills = ConcurrentHashMap<String, CompletableDeferred<MatchDto?>>()
    private val legacyMatchAttemptCooldownUntilMs = ConcurrentHashMap<String, Long>()
    private val globalLegacyBackfillLock = Any()
    private val globalLegacyBackfillTimestampsMs = ArrayDeque<Long>()
    private val globalLegacyBackfillSemaphore = kotlinx.coroutines.sync.Semaphore(MAX_CONCURRENT_GLOBAL_LEGACY_BACKFILLS)

    private val indexedPlayersUpsertedCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val indexedPlayersStaleSkippedCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val seasonStatsDbSavesCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val seasonStatsDbFailuresCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val lastRefreshPeakRetainedMatchDtos = java.util.concurrent.atomic.AtomicInteger(0)
    private val lastRefreshPeakCrossChunkRetainedMatchDtos = java.util.concurrent.atomic.AtomicInteger(0)
    private val lastRefreshPeakLiveMatchJsonBytes = java.util.concurrent.atomic.AtomicLong(0L)
    private val legacyRoleQuestBackfillAttemptsCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val legacyRoleQuestBackfillUpdatedCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val legacyRoleQuestBackfillFailedCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val legacyRoleQuestBackfillSingleflightJoinsCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val legacyRoleQuestBackfillCacheUpgradesCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val legacyRoleQuestBackfillSkippedBudgetCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val legacyRoleQuestBackfillSkippedGlobalBudgetCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val legacyRoleQuestBackfillSkippedMatchCooldownCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val legacyRoleQuestBackfillSkippedHeadroomCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val legacyRoleQuestBackfillSkippedRateCooldownCounter = java.util.concurrent.atomic.AtomicLong(0L)
    private val legacyRoleQuestBackfillSkippedCasOrTtlCounter = java.util.concurrent.atomic.AtomicLong(0L)

    private data class InFlightRefreshEntry(
        val deferred: CompletableDeferred<SummonerProfileDto?>,
        val priorityRef: java.util.concurrent.atomic.AtomicReference<ApiPriority>,
        val promotionSignal: CompletableDeferred<Unit>,
        val activeWaiters: java.util.concurrent.atomic.AtomicInteger,
        val workerJobRef: java.util.concurrent.atomic.AtomicReference<kotlinx.coroutines.Job?>
    )

    private data class RiotIdMappingEntry(
        val puuid: String,
        val ownerVerifiedAtMs: Long
    )

    /**
     * Compact constant-overhead season marker used ONLY when `playerSeasonStatsRepository == null` (Redis-only fallback).
     * Never retains `orderedMatchIds` (`2,100` strings) in heap: instead stores `matchCount`, `headMatchId`, `tailMatchId`,
     * a 64-bit rolling hash, and at most [MAX_REDIS_ONLY_EXCLUDED_IDS] (`64`) excluded IDs, validating against the
     * per-refresh deserialized `cachedProfile.allMatchIds`. Worst-case heap across [MAX_REDIS_ONLY_VERIFIED_SEASONS] (`64`)
     * entries is `<= 320 KiB` (`0 bytes` when `playerSeasonStatsRepository != null`).
     */
    private data class VerifiedRedisSeasonMarker(
        val seasonYear: Int,
        val matchCount: Int,
        val headMatchId: String,
        val tailMatchId: String,
        val idsRollingHash: Long,
        val boundedExcludedIds: Set<String>,
        val historyCapped: Boolean,
        val updatedAtMs: Long
    )

    data class ImmediateProfileLookupResult(
        val served: Boolean = false,
        val profile: SummonerProfileDto? = null
    )

    companion object {
        private const val RECENT_MATCHES_LIMIT = 20
        /** Retry-After hint for refreshes rejected by the global budget or the memory guard. */
        const val REFRESH_CAPACITY_RETRY_AFTER_SECONDS = 15L
        const val MAX_RIOT_ID_INDEX_ENTRIES = 512
        const val MAX_REDIS_ONLY_VERIFIED_SEASONS = 64
        const val MAX_REDIS_ONLY_EXCLUDED_IDS = 64
        private const val MAX_BG_REFRESH_COOLDOWN_ENTRIES = 256
        private const val MAX_MATCHES_FOR_PARTICIPANT_INDEXING = 20
        private const val MAX_INDEXED_PLAYERS_PER_BATCH = 200
        private const val MAX_OPTIMISTIC_LOCK_RETRIES = 2
        const val MAX_LEGACY_ROLE_QUEST_BACKFILLS_PER_CALL = 3
        const val MAX_GLOBAL_LEGACY_BACKFILLS_PER_WINDOW = 10
        const val GLOBAL_LEGACY_BACKFILL_WINDOW_MS = 60_000L
        const val MAX_CONCURRENT_GLOBAL_LEGACY_BACKFILLS = 2
        const val LEGACY_MATCH_ATTEMPT_COOLDOWN_MS = 30L * 60L * 1000L // 30m cooldown including failed attempts
        private const val MAX_TRACKED_LEGACY_COOLDOWN_KEYS = 2048
        private val ROLE_QUEST_QUEUE_IDS = setOf(400, 420, 440, 700)
        private val PROFILE_CACHE_TTL = Duration.ofDays(14)
        private val MATCH_CACHE_TTL = Duration.ofDays(60)
        val PROFILE_FRESHNESS_WINDOW: Duration = Duration.ofMinutes(5)
        val EXPLICIT_REFRESH_MIN_COOLDOWN: Duration = Duration.ofSeconds(60)
        /**
         * Maximum time an `Account-V1`-verified Riot-ID -> PUUID mapping may be served via immediate fresh/SWR lookup
         * without a new `Account-V1` ownership verification (`30m`). Cache hits never extend `ownerVerifiedAtMs`.
         */
        val MAX_UNVERIFIED_OWNER_SWR_AGE: Duration = Duration.ofMinutes(30)
        val PROFILE_LOCK_TTL: Duration = Duration.ofSeconds(60)
        const val LOCK_POLL_INTERVAL_MS = 250L
        const val LOCK_MAX_POLL_ATTEMPTS = 240 // Full 60s wait matching PROFILE_LOCK_TTL (240 * 250ms = 60s)
    }

    fun getDiscoveryAndSeasonWriteTelemetry(): Map<String, Long> {
        val indexStats = getInMemoryIndexTelemetry()
        return mapOf(
            "indexedPlayersUpserted" to indexedPlayersUpsertedCounter.get(),
            "indexedPlayersStaleSkipped" to indexedPlayersStaleSkippedCounter.get(),
            "seasonStatsDbSaves" to seasonStatsDbSavesCounter.get(),
            "seasonStatsDbFailures" to seasonStatsDbFailuresCounter.get(),
            "lastRefreshPeakRetainedMatchDtos" to lastRefreshPeakRetainedMatchDtos.get().toLong(),
            "lastRefreshPeakLiveMatchDtos" to lastRefreshPeakRetainedMatchDtos.get().toLong(),
            "lastRefreshPeakCrossChunkRetainedMatchDtos" to lastRefreshPeakCrossChunkRetainedMatchDtos.get().toLong(),
            "lastRefreshPeakLiveMatchJsonBytes" to lastRefreshPeakLiveMatchJsonBytes.get(),
            "legacyRoleQuestBackfillAttempts" to legacyRoleQuestBackfillAttemptsCounter.get(),
            "legacyRoleQuestBackfillUpdated" to legacyRoleQuestBackfillUpdatedCounter.get(),
            "legacyRoleQuestBackfillFailed" to legacyRoleQuestBackfillFailedCounter.get(),
            "legacyRoleQuestBackfillSingleflightJoins" to legacyRoleQuestBackfillSingleflightJoinsCounter.get(),
            "legacyRoleQuestBackfillCacheUpgrades" to legacyRoleQuestBackfillCacheUpgradesCounter.get(),
            "legacyRoleQuestBackfillSkippedBudget" to legacyRoleQuestBackfillSkippedBudgetCounter.get(),
            "legacyRoleQuestBackfillSkippedGlobalBudget" to legacyRoleQuestBackfillSkippedGlobalBudgetCounter.get(),
            "legacyRoleQuestBackfillSkippedMatchCooldown" to legacyRoleQuestBackfillSkippedMatchCooldownCounter.get(),
            "legacyRoleQuestBackfillSkippedHeadroom" to legacyRoleQuestBackfillSkippedHeadroomCounter.get(),
            "legacyRoleQuestBackfillSkippedRateCooldown" to legacyRoleQuestBackfillSkippedRateCooldownCounter.get(),
            "legacyRoleQuestBackfillSkippedCasOrTtl" to legacyRoleQuestBackfillSkippedCasOrTtlCounter.get()
        ) + indexStats
    }

    internal fun getInMemoryIndexTelemetry(): Map<String, Long> {
        val (riotCount, riotEstBytes) = synchronized(riotIdIndexLock) {
            var bytes = 64L
            for ((k, v) in riotIdToPuuidIndex) {
                bytes += 48L + (40L + k.length * 2L) + 32L + (40L + v.puuid.length * 2L)
            }
            riotIdToPuuidIndex.size.toLong() to bytes
        }
        val (seasonCount, seasonEstBytes) = synchronized(verifiedRedisOnlyLock) {
            var bytes = 64L
            for ((k, m) in verifiedCompleteRedisOnlySeasons) {
                var entryBytes = 80L + (40L + k.length * 2L) +
                    (40L + m.headMatchId.length * 2L) +
                    (40L + m.tailMatchId.length * 2L)
                for (ex in m.boundedExcludedIds) {
                    entryBytes += 32L + (40L + ex.length * 2L)
                }
                bytes += entryBytes
            }
            verifiedCompleteRedisOnlySeasons.size.toLong() to bytes
        }
        return mapOf(
            "riotIdIndexEntries" to riotCount,
            "riotIdIndexEstimatedRetainedBytes" to riotEstBytes,
            "verifiedRedisSeasonsEntries" to seasonCount,
            "verifiedRedisSeasonsEstimatedRetainedBytes" to seasonEstBytes
        )
    }

    private fun computeMatchIdsRollingHash(ids: List<String>): Long {
        var h = -3750763034362895579L // 64-bit FNV-1a offset basis
        for (id in ids) {
            for (i in id.indices) {
                h = (h xor id[i].code.toLong()) * 1099511628211L
            }
            h = (h xor 0xFFL) * 1099511628211L
        }
        return h
    }

    private fun measureDistinctLiveMatchDtos(
        perDtoBytesCache: java.util.IdentityHashMap<MatchDto, Long>,
        vararg collections: Iterable<MatchDto?>?
    ): Pair<Int, Long> {
        val identitySet = java.util.Collections.newSetFromMap(java.util.IdentityHashMap<MatchDto, Boolean>())
        var totalJsonBytes = 0L
        for (collection in collections) {
            if (collection == null) continue
            for (dto in collection) {
                if (dto != null && identitySet.add(dto)) {
                    val dtoBytes = perDtoBytesCache.getOrPut(dto) {
                        var count = 0L
                        val countingOut = object : java.io.OutputStream() {
                            override fun write(b: Int) { count++ }
                            override fun write(b: ByteArray, off: Int, len: Int) { count += len }
                        }
                        runCatching { objectMapper.writeValue(countingOut, dto) }
                        count
                    }
                    totalJsonBytes += dtoBytes
                }
            }
        }
        return identitySet.size to totalJsonBytes
    }

    internal fun hasMemoryHeadroomForSeasonBackfill(): Boolean {
        return try {
            val raw = memoryStatsProvider.sample()
            if (raw.jvmHeapMaxBytes <= 0L || raw.jvmHeapUsedBytes < 0L) {
                return false
            }
            val safeContainerCap = configuredContainerLimitBytes.coerceAtLeast(1L)
            val safeHeapMax = raw.jvmHeapMaxBytes
            val safeHeapUsed = raw.jvmHeapUsedBytes
            val hasBoundedContainerCgroupLimit = raw.cgroupMemoryMaxBytes != null &&
                raw.cgroupMemoryMaxBytes in 1L..2_147_483_648L
            if (hasBoundedContainerCgroupLimit) {
                val cgroupCurrent = raw.cgroupMemoryCurrentBytes
                if (cgroupCurrent == null || cgroupCurrent <= 0L) {
                    logger.warn(
                        "Bounded container cgroup limit={} detected with missing/invalid cgroupMemoryCurrentBytes={}; failing safe (false).",
                        raw.cgroupMemoryMaxBytes,
                        cgroupCurrent
                    )
                    return false
                }
            }
            val effectiveLimit = if (hasBoundedContainerCgroupLimit) {
                minOf(safeContainerCap, raw.cgroupMemoryMaxBytes!!)
            } else {
                safeHeapMax
            }
            val effectiveUsed = if (hasBoundedContainerCgroupLimit) {
                maxOf(raw.cgroupMemoryCurrentBytes!!, safeHeapUsed)
            } else {
                safeHeapUsed
            }
            if (effectiveLimit <= 0L) {
                return false
            }
            val freeBytes = (effectiveLimit - effectiveUsed).coerceAtLeast(0L)
            val ratio = effectiveUsed.toDouble() / effectiveLimit.toDouble()
            // The container ratio alone misses a full heap (heap max is a fraction of the container), so the
            // heap-aware refresh guard must agree as well.
            ratio.isFinite() && ratio < maxMemoryUtilizationRatio && freeBytes >= minFreeMemoryBytes &&
                refreshMemoryGuard.assess().pressure == RefreshMemoryPressure.NORMAL
        } catch (e: Exception) {
            logger.warn("Memory headroom sample failed during seasonal backfill guard; failing safe (false): {}", e.message)
            false
        }
    }

    private data class LoadedDurableSeasonState(
        val entityVersion: Long,
        val state: DurablePlayerSeasonStatsDto?
    )

    internal fun isValidDurableSeasonState(
        dto: DurablePlayerSeasonStatsDto?,
        expectedRegion: String,
        expectedPuuid: String,
        expectedSeasonYear: Int
    ): Boolean {
        if (dto == null) return false
        if (dto.schemaVersion != DurablePlayerSeasonStatsDto.CURRENT_SCHEMA_VERSION) return false
        if (!dto.region.equals(expectedRegion, ignoreCase = true)) return false
        if (dto.puuid != expectedPuuid) return false
        if (dto.seasonYear != expectedSeasonYear || dto.queueId != 420) return false
        if (dto.processedMatchIds.size > DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS) return false
        if (dto.processedMatchIds.distinct().size != dto.processedMatchIds.size) return false
        // Counters must equal the saved processed-ID ledger size (never outgrow or diverge from processedMatchIds)
        if (dto.overallCounters.totalGames < 0 || dto.overallCounters.totalGames != dto.processedMatchIds.size) return false
        if (dto.overallCounters.totalWins < 0 || dto.overallCounters.totalWins > dto.overallCounters.totalGames) return false
        if (dto.overallCounters.blueSideGames < 0 || dto.overallCounters.redSideGames < 0) return false
        if (dto.overallCounters.blueSideGames + dto.overallCounters.redSideGames > dto.overallCounters.totalGames) return false
        val champGamesSum = dto.championCounters.sumOf { it.games }
        if (champGamesSum != dto.overallCounters.totalGames) return false
        if (dto.pendingMatchIds.isNotEmpty() && dto.historyComplete) return false
        if (dto.historyCapped && dto.historyComplete) return false
        return true
    }

    private fun loadValidDurableSeasonState(
        region: String,
        puuid: String,
        seasonYear: Int
    ): LoadedDurableSeasonState? {
        val repo = playerSeasonStatsRepository ?: return null
        if (transactionTemplate == null) {
            seasonStatsDbFailuresCounter.incrementAndGet()
            throw IllegalStateException("PlayerSeasonStatsRepository is wired without a usable TransactionTemplate for $puuid ($region)")
        }
        val normalizedRegion = region.lowercase().trim()
        val entity = repo.findByRegionAndPuuidAndSeasonYearAndQueueId(normalizedRegion, puuid, seasonYear, 420)
            ?: return null
        if (entity.schemaVersion != DurablePlayerSeasonStatsDto.CURRENT_SCHEMA_VERSION) {
            logger.info(
                "Rebuilding durable season stats for {} ({}) due to stale schemaVersion={} != {}",
                puuid, normalizedRegion, entity.schemaVersion, DurablePlayerSeasonStatsDto.CURRENT_SCHEMA_VERSION
            )
            return LoadedDurableSeasonState(entityVersion = entity.version, state = null)
        }
        val dto = try {
            objectMapper.readValue(entity.stateJson, DurablePlayerSeasonStatsDto::class.java)
        } catch (e: Exception) {
            logger.warn("Rebuilding durable season stats for {} ({}) due to unreadable stateJson: {}", puuid, normalizedRegion, e.message)
            return LoadedDurableSeasonState(entityVersion = entity.version, state = null)
        }
        if (!isValidDurableSeasonState(dto, normalizedRegion, puuid, seasonYear)) {
            logger.warn("Rebuilding invalid durable season stats state for {} ({}) year={}", puuid, normalizedRegion, seasonYear)
            return LoadedDurableSeasonState(entityVersion = entity.version, state = null)
        }
        return LoadedDurableSeasonState(entityVersion = entity.version, state = dto)
    }

    /**
     * Atomically persists [state] to `player_season_stats` with `@Version` optimistic locking and
     * bounded version-conflict retry (`0..MAX_OPTIMISTIC_LOCK_RETRIES`, up to 3 total DB attempts).
     *
     * Executes ZERO HTTP or Redis calls inside the database transaction. Returns the exact committed
     * [DurablePlayerSeasonStatsDto] (including any concurrent merge) so the caller updates Redis
     * `player:profile` with the authoritative committed totals. Throws [IllegalStateException] if
     * persistence fails so durability failure is never hidden behind a stale/uncommitted Redis write.
     */
    private fun persistDurableSeasonState(
        state: DurablePlayerSeasonStatsDto,
        expectedPreviousVersion: Long?,
        isFullRebuild: Boolean = false,
        newlyFoldedDeltas: List<SingleMatchAdditiveDelta> = emptyList(),
        evictedDeltas: List<SingleMatchAdditiveDelta> = emptyList(),
        effectiveSeasonalWindowIds: List<String> = emptyList(),
        rawFetchHitSafetyLimit: Boolean = false,
        rawFetchTruncatedByLedgerCap: Boolean = false,
        paginationExhaustedCleanly: Boolean = true,
        stoppedForMemoryHeadroom: Boolean = false
    ): DurablePlayerSeasonStatsDto {
        val repo = playerSeasonStatsRepository
            ?: throw IllegalStateException("Cannot call persistDurableSeasonState without PlayerSeasonStatsRepository")
        val tx = transactionTemplate
        if (tx == null) {
            seasonStatsDbFailuresCounter.incrementAndGet()
            throw IllegalStateException("Refusing to persist durable season stats for ${state.puuid} (${state.region}) without wired TransactionTemplate")
        }
        val normalizedRegion = state.region.lowercase().trim()
        var lastError: Throwable? = null

        for (attempt in 0..MAX_OPTIMISTIC_LOCK_RETRIES) {
            try {
                val committedState = tx.execute {
                    val existing = repo.findByRegionAndPuuidAndSeasonYearAndQueueId(
                        region = normalizedRegion,
                        puuid = state.puuid,
                        seasonYear = state.seasonYear,
                        queueId = state.queueId
                    )
                    if (existing != null) {
                        val existingDto = if (existing.schemaVersion == DurablePlayerSeasonStatsDto.CURRENT_SCHEMA_VERSION) {
                            runCatching {
                                objectMapper.readValue(existing.stateJson, DurablePlayerSeasonStatsDto::class.java)
                            }.getOrNull()?.takeIf {
                                isValidDurableSeasonState(it, normalizedRegion, state.puuid, state.seasonYear)
                            }
                        } else {
                            null
                        }

                        val stateToPersist = when {
                            attempt == 0 && expectedPreviousVersion != null && existing.version == expectedPreviousVersion -> {
                                state
                            }
                            existingDto == null && isFullRebuild -> {
                                // Existing DB row has a stale schemaVersion or unreadable stateJson and this refresh computed a full rebuild
                                state
                            }
                            else -> {
                                if (attempt == 0 && newlyFoldedDeltas.isEmpty() && evictedDeltas.isEmpty()) {
                                    throw IllegalStateException(
                                        "Optimistic version mismatch on player_season_stats for ${state.puuid} ($normalizedRegion): expected=$expectedPreviousVersion, actual=${existing.version}"
                                    )
                                }
                                mergeRefreshDeltaOntoExistingDbState(
                                    existingDto = existingDto ?: throw IllegalStateException(
                                        "Cannot merge incremental delta onto incompatible/stale concurrent DB state for ${state.puuid} ($normalizedRegion)"
                                    ),
                                    candidateState = state,
                                    newlyFoldedDeltas = newlyFoldedDeltas,
                                    evictedDeltas = evictedDeltas,
                                    effectiveSeasonalWindowIds = effectiveSeasonalWindowIds,
                                    rawFetchHitSafetyLimit = rawFetchHitSafetyLimit,
                                    rawFetchTruncatedByLedgerCap = rawFetchTruncatedByLedgerCap,
                                    paginationExhaustedCleanly = paginationExhaustedCleanly,
                                    stoppedForMemoryHeadroom = stoppedForMemoryHeadroom
                                )
                            }
                        }
                        val nowInstant = Instant.ofEpochMilli(stateToPersist.updatedAtEpochMilli.takeIf { it > 0L } ?: timeProvider.now())
                        existing.schemaVersion = stateToPersist.schemaVersion
                        existing.foldedGamesCount = stateToPersist.processedMatchIds.size
                        existing.pendingGamesCount = stateToPersist.pendingMatchIds.size
                        existing.historyCapped = stateToPersist.historyCapped
                        existing.historyComplete = stateToPersist.historyComplete
                        existing.stateJson = objectMapper.writeValueAsString(stateToPersist)
                        existing.updatedAt = nowInstant
                        repo.saveAndFlush(existing)
                        stateToPersist
                    } else {
                        if (attempt == 0 && expectedPreviousVersion != null) {
                            throw IllegalStateException(
                                "Expected existing player_season_stats version=$expectedPreviousVersion for ${state.puuid} ($normalizedRegion), but row was absent"
                            )
                        }
                        val nowInstant = Instant.ofEpochMilli(state.updatedAtEpochMilli.takeIf { it > 0L } ?: timeProvider.now())
                        val created = com.pride.summoner_searcher_api.model.PlayerSeasonStatsEntity(
                            region = normalizedRegion,
                            puuid = state.puuid,
                            seasonYear = state.seasonYear,
                            queueId = state.queueId,
                            schemaVersion = state.schemaVersion,
                            foldedGamesCount = state.processedMatchIds.size,
                            pendingGamesCount = state.pendingMatchIds.size,
                            historyCapped = state.historyCapped,
                            historyComplete = state.historyComplete,
                            stateJson = objectMapper.writeValueAsString(state),
                            updatedAt = nowInstant
                        )
                        repo.saveAndFlush(created)
                        state
                    }
                }
                if (committedState != null) {
                    seasonStatsDbSavesCounter.incrementAndGet()
                    return committedState
                }
            } catch (e: Exception) {
                lastError = e
                val canRetryConflict = attempt < MAX_OPTIMISTIC_LOCK_RETRIES &&
                    (newlyFoldedDeltas.isNotEmpty() || evictedDeltas.isNotEmpty() || isFullRebuild)
                if (canRetryConflict) {
                    logger.info(
                        "Retrying durable season stats persistence for {} ({}) after version conflict on attempt {}/{}: {}",
                        state.puuid, normalizedRegion, attempt + 1, MAX_OPTIMISTIC_LOCK_RETRIES + 1, e.message
                    )
                    continue
                }
                break
            }
        }
        seasonStatsDbFailuresCounter.incrementAndGet()
        throw IllegalStateException(
            "Failed to persist durable season stats for ${state.puuid} ($normalizedRegion) year=${state.seasonYear}",
            lastError
        )
    }

    private fun mergeRefreshDeltaOntoExistingDbState(
        existingDto: DurablePlayerSeasonStatsDto,
        candidateState: DurablePlayerSeasonStatsDto,
        newlyFoldedDeltas: List<SingleMatchAdditiveDelta>,
        evictedDeltas: List<SingleMatchAdditiveDelta>,
        effectiveSeasonalWindowIds: List<String>,
        rawFetchHitSafetyLimit: Boolean,
        rawFetchTruncatedByLedgerCap: Boolean,
        paginationExhaustedCleanly: Boolean,
        stoppedForMemoryHeadroom: Boolean
    ): DurablePlayerSeasonStatsDto {
        val normalizedRegion = candidateState.region.lowercase().trim()

        val mergedAcc = MatchStatsAccumulator(candidateState.puuid)
        mergedAcc.restoreFromAdditiveSnapshots(existingDto.overallCounters, existingDto.championCounters)
        val mergedFoldedSet = LinkedHashSet<String>(existingDto.processedMatchIds)
        val addedDeltasDuringMerge = ArrayList<SingleMatchAdditiveDelta>()
        for (delta in newlyFoldedDeltas) {
            if (delta.matchId !in mergedFoldedSet) {
                mergedFoldedSet.add(delta.matchId)
                mergedAcc.addDelta(delta)
                addedDeltasDuringMerge.add(delta)
            }
        }

        val mergedExcludedSet = LinkedHashSet<String>(existingDto.excludedMatchIds)
        for (exId in candidateState.excludedMatchIds) {
            if (exId !in mergedFoldedSet && mergedExcludedSet.size < DurablePlayerSeasonStatsDto.MAX_EXCLUDED_MATCH_IDS) {
                mergedExcludedSet.add(exId)
            }
        }

        val windowList = if (effectiveSeasonalWindowIds.isNotEmpty()) {
            effectiveSeasonalWindowIds
        } else {
            (candidateState.processedMatchIds + existingDto.processedMatchIds).distinct()
        }
        val windowSet = windowList.toHashSet()
        val allOrderedMerged = ArrayList<String>(mergedFoldedSet.size)
        for (id in windowList) {
            if (id in mergedFoldedSet) {
                allOrderedMerged.add(id)
            }
        }
        for (id in mergedFoldedSet) {
            if (id !in windowSet) {
                allOrderedMerged.add(id)
            }
        }

        val evictedDuringMergeSet = HashSet<String>()
        val rolledBackToPendingSet = LinkedHashSet<String>()
        var hitLedgerCapDuringMerge = false
        if (allOrderedMerged.size > DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS) {
            hitLedgerCapDuringMerge = true
            val knownDeltasById = LinkedHashMap<String, SingleMatchAdditiveDelta>()
            for (d in evictedDeltas) knownDeltasById[d.matchId] = d
            for (d in newlyFoldedDeltas) knownDeltasById[d.matchId] = d

            val overflowTailIds = allOrderedMerged.drop(DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS)
            for (tailId in overflowTailIds) {
                if (mergedFoldedSet.size <= DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS) break
                val knownDelta = knownDeltasById[tailId]
                if (knownDelta != null && tailId in mergedFoldedSet) {
                    mergedAcc.subtractDelta(knownDelta)
                    mergedFoldedSet.remove(tailId)
                    evictedDuringMergeSet.add(tailId)
                }
            }
            while (mergedFoldedSet.size > DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS &&
                addedDeltasDuringMerge.isNotEmpty()
            ) {
                val rolledBack = addedDeltasDuringMerge.removeAt(addedDeltasDuringMerge.lastIndex)
                if (mergedFoldedSet.remove(rolledBack.matchId)) {
                    mergedAcc.subtractDelta(rolledBack)
                    rolledBackToPendingSet.add(rolledBack.matchId)
                }
            }
        }

        val orderedProcessed = ArrayList<String>(
            mergedFoldedSet.size.coerceAtMost(DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS)
        )
        for (id in allOrderedMerged) {
            if (id in mergedFoldedSet && orderedProcessed.size < DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS) {
                orderedProcessed.add(id)
            }
        }

        // Preserve all unresolved pending IDs from both existingDto and candidateState (even if absent from current windowList)
        val candidatePendingUnion = LinkedHashSet<String>()
        candidatePendingUnion.addAll(existingDto.pendingMatchIds)
        candidatePendingUnion.addAll(candidateState.pendingMatchIds)
        candidatePendingUnion.addAll(rolledBackToPendingSet)
        for (id in windowList) {
            if (id !in mergedFoldedSet && id !in mergedExcludedSet && id !in evictedDuringMergeSet) {
                candidatePendingUnion.add(id)
            }
        }
        val orderedPending = ArrayList<String>()
        for (id in windowList) {
            if (id in candidatePendingUnion &&
                id !in mergedFoldedSet &&
                id !in mergedExcludedSet &&
                id !in evictedDuringMergeSet &&
                orderedPending.size < DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS
            ) {
                orderedPending.add(id)
            }
        }
        for (id in candidatePendingUnion) {
            if (id !in windowSet &&
                id !in mergedFoldedSet &&
                id !in mergedExcludedSet &&
                id !in evictedDuringMergeSet &&
                orderedPending.size < DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS
            ) {
                orderedPending.add(id)
            }
        }

        val mergedHitBoundary = existingDto.hitPreSeasonBoundary || candidateState.hitPreSeasonBoundary
        val mergedBoundaryId = candidateState.firstPreSeasonMatchId ?: existingDto.firstPreSeasonMatchId
        val mergedPaginationCoversSeasonHistory = paginationExhaustedCleanly ||
            mergedHitBoundary ||
            (existingDto.historyComplete &&
                windowList.any { it in existingDto.processedMatchIds || it in existingDto.excludedMatchIds })
        val isCapped = existingDto.historyCapped ||
            candidateState.historyCapped ||
            hitLedgerCapDuringMerge ||
            rawFetchTruncatedByLedgerCap ||
            (!mergedHitBoundary && rawFetchHitSafetyLimit)
        val isComplete = !isCapped &&
            mergedPaginationCoversSeasonHistory &&
            !stoppedForMemoryHeadroom &&
            orderedPending.isEmpty() &&
            windowList.all { it in mergedFoldedSet || it in mergedExcludedSet }

        val (overallSnap, champSnaps) = mergedAcc.toAdditiveSnapshots()
        return DurablePlayerSeasonStatsDto(
            schemaVersion = DurablePlayerSeasonStatsDto.CURRENT_SCHEMA_VERSION,
            region = normalizedRegion,
            puuid = candidateState.puuid,
            seasonYear = candidateState.seasonYear,
            queueId = candidateState.queueId,
            processedMatchIds = orderedProcessed,
            pendingMatchIds = orderedPending,
            excludedMatchIds = mergedExcludedSet.take(DurablePlayerSeasonStatsDto.MAX_EXCLUDED_MATCH_IDS),
            hitPreSeasonBoundary = mergedHitBoundary,
            firstPreSeasonMatchId = mergedBoundaryId,
            historyCapped = isCapped,
            historyComplete = isComplete,
            overallCounters = overallSnap,
            championCounters = champSnaps,
            updatedAtEpochMilli = timeProvider.now()
        )
    }

    /**
     * Generates a unique key for storing a player's profile in Redis.
     */
    private fun getProfileCacheKey(puuid: String, region: String) = "player:profile:${region.lowercase()}:$puuid"
    
    private fun getMatchCacheKey(matchId: String, region: String) = "match:${region.lowercase()}:$matchId"

    private fun getLockKey(puuid: String, region: String) = "lock:profile:${region.lowercase()}:$puuid"

    private fun getRefreshCooldownKey(puuid: String, region: String) =
        "cooldown:profile:refresh:${region.lowercase()}:$puuid"

    private fun getFlightKey(puuid: String, region: String) = "${region.lowercase()}:$puuid"

    /**
     * True when a match is completely absent from Redis and must be fetched for full-season stats accuracy.
     */
    private fun isMissingForSeasonStats(cached: MatchDto?): Boolean {
        return cached?.info == null
    }

    /**
     * True when a match is missing or lacks enriched fields (`gameVersion`, `teams`) needed for
     * recent-20 match display, patch badges, and `improvementStats` objective control.
     */
    private fun needsMatchBackfill(cached: MatchDto?): Boolean {
        val info = cached?.info ?: return true
        return info.gameVersion == null || info.teams == null
    }

    private fun parseMajorPatch(gameVersion: String?): Int? {
        val trimmed = gameVersion?.trim()?.takeIf { it.isNotEmpty() } ?: return null
        return trimmed.substringBefore('.').toIntOrNull()
    }

    /**
     * Narrow, idempotent eligibility predicate for recovering Season 2026 `roleBoundItem` on legacy
     * 60-day Redis `MatchDto` entries cached before `ParticipantDto.roleBoundItem` existed:
     * - Never triggers on entries already stamped with `dtoSchemaVersion >= CURRENT_DTO_SCHEMA_VERSION` (at-most-once).
     * - Never triggers on pre-2026 patches (`major < 16`), non-Role-Quest queues, remakes/aborts (`< 180s`), or synthetic `< 10` participant test fixtures.
     * - Does NOT block `isProfileReadyForImmediateServe` warm reads.
     */
    internal fun needsLegacyRoleQuestRefresh(cached: MatchDto?): Boolean {
        if (cached == null) return false
        if ((cached.dtoSchemaVersion ?: 0) >= MatchDto.CURRENT_DTO_SCHEMA_VERSION) return false
        val info = cached.info ?: return false
        if (info.queueId !in ROLE_QUEST_QUEUE_IDS) return false
        val majorPatch = parseMajorPatch(info.gameVersion) ?: return false
        if (majorPatch < 16) return false
        if ((info.gameDuration ?: 0L) < 180L) return false
        val participants = info.participants
        if (participants.size < 10) return false
        if (participants.any { it.gameEndedInEarlySurrender == true }) return false
        return participants.all { it.roleBoundItem == null }
    }

    private fun tryAcquireGlobalLegacyBackfillBudgetSlot(nowMs: Long): Boolean {
        synchronized(globalLegacyBackfillLock) {
            val cutoff = nowMs - GLOBAL_LEGACY_BACKFILL_WINDOW_MS
            while (globalLegacyBackfillTimestampsMs.isNotEmpty() && globalLegacyBackfillTimestampsMs.first() <= cutoff) {
                globalLegacyBackfillTimestampsMs.removeFirst()
            }
            if (globalLegacyBackfillTimestampsMs.size >= MAX_GLOBAL_LEGACY_BACKFILLS_PER_WINDOW) {
                return false
            }
            globalLegacyBackfillTimestampsMs.addLast(nowMs)
            return true
        }
    }

    private fun recordLegacyMatchAttemptCooldown(singleflightKey: String, nowMs: Long) {
        if (legacyMatchAttemptCooldownUntilMs.size >= MAX_TRACKED_LEGACY_COOLDOWN_KEYS) {
            val iter = legacyMatchAttemptCooldownUntilMs.entries.iterator()
            var removed = 0
            while (iter.hasNext() && removed < 256) {
                val entry = iter.next()
                if (entry.value <= nowMs || removed < 64) {
                    iter.remove()
                    removed++
                }
            }
        }
        legacyMatchAttemptCooldownUntilMs[singleflightKey] = nowMs + LEGACY_MATCH_ATTEMPT_COOLDOWN_MS
    }

    private enum class SingleLegacyBackfillStatus {
        UPDATED_FROM_API,
        UPGRADED_FROM_CACHE,
        JOINED_SINGLEFLIGHT_UPDATED,
        JOINED_SINGLEFLIGHT_FAILED,
        FAILED_API,
        SKIPPED_MATCH_COOLDOWN,
        SKIPPED_GLOBAL_BUDGET,
        SKIPPED_HEADROOM,
        SKIPPED_RATE_COOLDOWN,
        SKIPPED_CAS_OR_TTL
    }

    private data class SingleLegacyBackfillOutcome(
        val status: SingleLegacyBackfillStatus,
        val match: MatchDto? = null,
        val failureReason: String? = null,
        val consumedCallBudget: Boolean = false
    )

    private sealed class PermitExecutionResult {
        data class UpgradedFromCache(val match: MatchDto) : PermitExecutionResult()
        data class Skipped(val status: SingleLegacyBackfillStatus) : PermitExecutionResult()
        data class Fetched(
            val expectedRawPayload: String,
            val fetched: MatchDto?,
            val failureReason: String?
        ) : PermitExecutionResult()
    }

    private suspend fun refreshSingleLegacyMatchSingleflight(
        matchId: String,
        normalizedRegion: String
    ): SingleLegacyBackfillOutcome {
        val singleflightKey = "$normalizedRegion:$matchId"
        val matchCacheKey = getMatchCacheKey(matchId, normalizedRegion)

        var joinedDeferred: CompletableDeferred<MatchDto?>? = null
        val ownDeferred = CompletableDeferred<MatchDto?>()
        legacyBackfillMutex.withLock {
            val existing = inFlightLegacyMatchBackfills[singleflightKey]
            if (existing != null) {
                joinedDeferred = existing
            } else {
                inFlightLegacyMatchBackfills[singleflightKey] = ownDeferred
            }
        }

        if (joinedDeferred != null) {
            legacyRoleQuestBackfillSingleflightJoinsCounter.incrementAndGet()
            val joinedResult = joinedDeferred!!.await()
            kotlin.coroutines.coroutineContext.ensureActive()
            return if (joinedResult != null) {
                SingleLegacyBackfillOutcome(SingleLegacyBackfillStatus.JOINED_SINGLEFLIGHT_UPDATED, joinedResult)
            } else {
                SingleLegacyBackfillOutcome(SingleLegacyBackfillStatus.JOINED_SINGLEFLIGHT_FAILED)
            }
        }

        try {
            kotlin.coroutines.coroutineContext.ensureActive()

            // Read versioned existing Redis entry; fail closed if missing, unparseable, or TTL unknown/persistent
            val preVersioned = redisCacheService.getVersioned(matchCacheKey, MatchDto::class.java)
            if (preVersioned != null && preVersioned.value.info != null && !needsLegacyRoleQuestRefresh(preVersioned.value)) {
                legacyRoleQuestBackfillCacheUpgradesCounter.incrementAndGet()
                ownDeferred.complete(preVersioned.value)
                return SingleLegacyBackfillOutcome(SingleLegacyBackfillStatus.UPGRADED_FROM_CACHE, preVersioned.value)
            }
            val preKnownTtl = if (preVersioned?.value?.info != null) {
                redisCacheService.getRemainingTtl(matchCacheKey)?.takeIf { !it.isZero && !it.isNegative }
            } else {
                null
            }
            if (preVersioned == null || preKnownTtl == null) {
                legacyRoleQuestBackfillSkippedCasOrTtlCounter.incrementAndGet()
                ownDeferred.complete(null)
                return SingleLegacyBackfillOutcome(SingleLegacyBackfillStatus.SKIPPED_CAS_OR_TTL)
            }

            // Fast-fail pre-queue checks before waiting on global Semaphore(2)
            val preNowMs = timeProvider.now()
            val preCooldownUntil = legacyMatchAttemptCooldownUntilMs[singleflightKey]
            if (preCooldownUntil != null && preNowMs < preCooldownUntil) {
                legacyRoleQuestBackfillSkippedMatchCooldownCounter.incrementAndGet()
                ownDeferred.complete(null)
                return SingleLegacyBackfillOutcome(SingleLegacyBackfillStatus.SKIPPED_MATCH_COOLDOWN)
            }

            if (!hasMemoryHeadroomForSeasonBackfill()) {
                legacyRoleQuestBackfillSkippedHeadroomCounter.incrementAndGet()
                ownDeferred.complete(null)
                return SingleLegacyBackfillOutcome(SingleLegacyBackfillStatus.SKIPPED_HEADROOM)
            }

            if (riotApiService.getActiveRetryAfterWaitMs(normalizedRegion) > 0L) {
                legacyRoleQuestBackfillSkippedRateCooldownCounter.incrementAndGet()
                ownDeferred.complete(null)
                return SingleLegacyBackfillOutcome(SingleLegacyBackfillStatus.SKIPPED_RATE_COOLDOWN)
            }

            // Re-check all admission/TTL/headroom/Retry-After guards INSIDE global Semaphore(2) immediately before outbound HTTP
            val permitResult = globalLegacyBackfillSemaphore.withPermit {
                kotlin.coroutines.coroutineContext.ensureActive()

                val permitVersioned = redisCacheService.getVersioned(matchCacheKey, MatchDto::class.java)
                if (permitVersioned != null && permitVersioned.value.info != null && !needsLegacyRoleQuestRefresh(permitVersioned.value)) {
                    PermitExecutionResult.UpgradedFromCache(permitVersioned.value)
                } else {
                    val permitKnownTtl = if (permitVersioned?.value?.info != null) {
                        redisCacheService.getRemainingTtl(matchCacheKey)?.takeIf { !it.isZero && !it.isNegative }
                    } else {
                        null
                    }
                    if (permitVersioned == null || permitKnownTtl == null) {
                        PermitExecutionResult.Skipped(SingleLegacyBackfillStatus.SKIPPED_CAS_OR_TTL)
                    } else {
                        val permitNowMs = timeProvider.now()
                        val permitCooldownUntil = legacyMatchAttemptCooldownUntilMs[singleflightKey]
                        when {
                            permitCooldownUntil != null && permitNowMs < permitCooldownUntil ->
                                PermitExecutionResult.Skipped(SingleLegacyBackfillStatus.SKIPPED_MATCH_COOLDOWN)
                            !hasMemoryHeadroomForSeasonBackfill() ->
                                PermitExecutionResult.Skipped(SingleLegacyBackfillStatus.SKIPPED_HEADROOM)
                            riotApiService.getActiveRetryAfterWaitMs(normalizedRegion) > 0L ->
                                PermitExecutionResult.Skipped(SingleLegacyBackfillStatus.SKIPPED_RATE_COOLDOWN)
                            !tryAcquireGlobalLegacyBackfillBudgetSlot(permitNowMs) ->
                                PermitExecutionResult.Skipped(SingleLegacyBackfillStatus.SKIPPED_GLOBAL_BUDGET)
                            else -> {
                                // Record per-match attempt cooldown BEFORE outbound call so failed attempts also cool down for 30m
                                recordLegacyMatchAttemptCooldown(singleflightKey, permitNowMs)
                                legacyRoleQuestBackfillAttemptsCounter.incrementAndGet()
                                val failureReason = java.util.concurrent.atomic.AtomicReference<String?>(null)
                                val fetched = try {
                                    riotApiService.getMatchByIdLowPriority(
                                        matchId = matchId,
                                        region = normalizedRegion,
                                        maxRetries = 0,
                                        failureReasonHolder = failureReason
                                    )
                                } catch (e: kotlinx.coroutines.CancellationException) {
                                    throw e
                                } catch (_: Exception) {
                                    null
                                }
                                PermitExecutionResult.Fetched(
                                    expectedRawPayload = permitVersioned.rawPayload,
                                    fetched = fetched,
                                    failureReason = failureReason.get()
                                )
                            }
                        }
                    }
                }
            }

            kotlin.coroutines.coroutineContext.ensureActive()

            return when (permitResult) {
                is PermitExecutionResult.UpgradedFromCache -> {
                    legacyRoleQuestBackfillCacheUpgradesCounter.incrementAndGet()
                    ownDeferred.complete(permitResult.match)
                    SingleLegacyBackfillOutcome(SingleLegacyBackfillStatus.UPGRADED_FROM_CACHE, permitResult.match)
                }
                is PermitExecutionResult.Skipped -> {
                    when (permitResult.status) {
                        SingleLegacyBackfillStatus.SKIPPED_CAS_OR_TTL -> legacyRoleQuestBackfillSkippedCasOrTtlCounter.incrementAndGet()
                        SingleLegacyBackfillStatus.SKIPPED_MATCH_COOLDOWN -> legacyRoleQuestBackfillSkippedMatchCooldownCounter.incrementAndGet()
                        SingleLegacyBackfillStatus.SKIPPED_HEADROOM -> legacyRoleQuestBackfillSkippedHeadroomCounter.incrementAndGet()
                        SingleLegacyBackfillStatus.SKIPPED_RATE_COOLDOWN -> legacyRoleQuestBackfillSkippedRateCooldownCounter.incrementAndGet()
                        SingleLegacyBackfillStatus.SKIPPED_GLOBAL_BUDGET -> legacyRoleQuestBackfillSkippedGlobalBudgetCounter.incrementAndGet()
                        else -> {}
                    }
                    ownDeferred.complete(null)
                    SingleLegacyBackfillOutcome(permitResult.status)
                }
                is PermitExecutionResult.Fetched -> {
                    val fetched = permitResult.fetched
                    if (fetched?.info != null &&
                        fetched.info.participants.isNotEmpty() &&
                        (fetched.metadata?.matchId == null || fetched.metadata.matchId == matchId)
                    ) {
                        // Stamp ONLY freshly decoded Riot Match-V5 responses; write ONLY via atomic CAS preserving remaining PTTL
                        val freshStamped = if ((fetched.dtoSchemaVersion ?: 0) >= MatchDto.CURRENT_DTO_SCHEMA_VERSION) {
                            fetched
                        } else {
                            fetched.copy(dtoSchemaVersion = MatchDto.CURRENT_DTO_SCHEMA_VERSION)
                        }
                        val casCommitted = redisCacheService.compareAndSetPreservingTtl(
                            key = matchCacheKey,
                            expectedRawPayload = permitResult.expectedRawPayload,
                            newValue = freshStamped
                        )
                        if (casCommitted) {
                            legacyRoleQuestBackfillUpdatedCounter.incrementAndGet()
                            ownDeferred.complete(freshStamped)
                            SingleLegacyBackfillOutcome(
                                status = SingleLegacyBackfillStatus.UPDATED_FROM_API,
                                match = freshStamped,
                                consumedCallBudget = true
                            )
                        } else {
                            val afterRace = redisCacheService.getVersioned(matchCacheKey, MatchDto::class.java)?.value
                            if (afterRace?.info != null && !needsLegacyRoleQuestRefresh(afterRace)) {
                                legacyRoleQuestBackfillCacheUpgradesCounter.incrementAndGet()
                                ownDeferred.complete(afterRace)
                                SingleLegacyBackfillOutcome(
                                    status = SingleLegacyBackfillStatus.UPGRADED_FROM_CACHE,
                                    match = afterRace,
                                    consumedCallBudget = true
                                )
                            } else {
                                legacyRoleQuestBackfillSkippedCasOrTtlCounter.incrementAndGet()
                                ownDeferred.complete(null)
                                SingleLegacyBackfillOutcome(
                                    status = SingleLegacyBackfillStatus.SKIPPED_CAS_OR_TTL,
                                    consumedCallBudget = true
                                )
                            }
                        }
                    } else {
                        legacyRoleQuestBackfillFailedCounter.incrementAndGet()
                        ownDeferred.complete(null)
                        SingleLegacyBackfillOutcome(
                            status = SingleLegacyBackfillStatus.FAILED_API,
                            failureReason = permitResult.failureReason,
                            consumedCallBudget = true
                        )
                    }
                }
            }
        } catch (t: Throwable) {
            ownDeferred.complete(null)
            throw t
        } finally {
            legacyBackfillMutex.withLock {
                inFlightLegacyMatchBackfills.remove(singleflightKey, ownDeferred)
            }
        }
    }

    /**
     * Bounded, globally rate-capped, singleflight, cancellation-safe legacy `MatchDto` refresh.
     * - Disabled by default (`legacyRoleQuestBackfillEnabled = false`) so existing Redis cache is untouched unless opted in.
     * - Enforces per-call cap (`3`), global sliding-window cap (`10/min`) + global concurrency semaphore (`2`),
     *   per-match singleflight, and 30m per-match attempt cooldown (including failed attempts).
     * - Fails closed when existing Redis entry or positive remaining TTL is missing/persistent/changed concurrently,
     *   updating existing keys strictly via atomic compare-and-set preserving remaining `PTTL`.
     */
    internal suspend fun refreshLegacyRoleQuestMatchesBounded(
        matches: List<MatchDto>,
        region: String,
        excludedIds: Set<String> = emptySet(),
        maxBackfills: Int = MAX_LEGACY_ROLE_QUEST_BACKFILLS_PER_CALL
    ): Pair<List<MatchDto>, Int> {
        kotlin.coroutines.coroutineContext.ensureActive()
        if (!legacyRoleQuestBackfillEnabled || matches.isEmpty() || maxBackfills <= 0) {
            return matches to 0
        }

        val normalizedRegion = region.trim().lowercase()
        val eligibleIndices = ArrayList<Int>()
        for (i in matches.indices) {
            val candidate = matches[i]
            val mid = candidate.metadata?.matchId?.trim()?.takeIf { it.isNotEmpty() } ?: continue
            if (mid in excludedIds) continue
            if (needsLegacyRoleQuestRefresh(candidate)) {
                eligibleIndices.add(i)
            }
        }
        if (eligibleIndices.isEmpty()) return matches to 0

        val updatedList = matches.toMutableList()
        var callBudgetConsumed = 0
        var updatedCount = 0

        for ((pos, matchIdx) in eligibleIndices.withIndex()) {
            kotlin.coroutines.coroutineContext.ensureActive()
            if (callBudgetConsumed >= maxBackfills) {
                legacyRoleQuestBackfillSkippedBudgetCounter.addAndGet((eligibleIndices.size - pos).toLong())
                break
            }

            val targetMatch = updatedList[matchIdx]
            val matchId = targetMatch.metadata?.matchId?.trim()?.takeIf { it.isNotEmpty() } ?: continue

            val outcome = refreshSingleLegacyMatchSingleflight(matchId, normalizedRegion)
            if (outcome.consumedCallBudget) {
                callBudgetConsumed++
            }
            when (outcome.status) {
                SingleLegacyBackfillStatus.UPDATED_FROM_API,
                SingleLegacyBackfillStatus.UPGRADED_FROM_CACHE,
                SingleLegacyBackfillStatus.JOINED_SINGLEFLIGHT_UPDATED -> {
                    updatedList[matchIdx] = outcome.match!!
                    updatedCount++
                }
                SingleLegacyBackfillStatus.FAILED_API -> {
                    if (outcome.failureReason == "HTTP_429_TOO_MANY_REQUESTS" || outcome.failureReason == "RATE_LIMIT_COOLDOWN") {
                        val remaining = eligibleIndices.size - (pos + 1)
                        if (remaining > 0) {
                            legacyRoleQuestBackfillSkippedRateCooldownCounter.addAndGet(remaining.toLong())
                        }
                        break
                    }
                }
                SingleLegacyBackfillStatus.SKIPPED_HEADROOM -> {
                    val remaining = eligibleIndices.size - (pos + 1)
                    if (remaining > 0) {
                        legacyRoleQuestBackfillSkippedHeadroomCounter.addAndGet(remaining.toLong())
                    }
                    break
                }
                SingleLegacyBackfillStatus.SKIPPED_RATE_COOLDOWN -> {
                    val remaining = eligibleIndices.size - (pos + 1)
                    if (remaining > 0) {
                        legacyRoleQuestBackfillSkippedRateCooldownCounter.addAndGet(remaining.toLong())
                    }
                    break
                }
                SingleLegacyBackfillStatus.SKIPPED_GLOBAL_BUDGET -> {
                    val remaining = eligibleIndices.size - (pos + 1)
                    if (remaining > 0) {
                        legacyRoleQuestBackfillSkippedGlobalBudgetCounter.addAndGet(remaining.toLong())
                    }
                    break
                }
                SingleLegacyBackfillStatus.SKIPPED_MATCH_COOLDOWN,
                SingleLegacyBackfillStatus.SKIPPED_CAS_OR_TTL,
                SingleLegacyBackfillStatus.JOINED_SINGLEFLIGHT_FAILED -> {
                    // Continue checking next eligible displayed match
                }
            }
        }

        return updatedList to updatedCount
    }

    private fun hasTimelineEvidenceInSlice(
        totalGamesConsidered: Int,
        excludedMissingTimelineGames: Int,
        phaseFarming: com.pride.summoner_searcher_api.dto.PhaseFarmingStatsDto,
        leadRetention: com.pride.summoner_searcher_api.dto.LeadRetentionStatsDto,
        deathCost: DeathCostStatsDto,
        unspentGold: com.pride.summoner_searcher_api.dto.UnspentGoldStatsDto,
        teamObjectives: TeamObjectivesStatsDto
    ): Boolean {
        return excludedMissingTimelineGames < totalGamesConsidered ||
            phaseFarming.perMatch.isNotEmpty() ||
            phaseFarming.min10To20.eligibleGames > 0 ||
            phaseFarming.min20ToEnd.eligibleGames > 0 ||
            leadRetention.perMatch.isNotEmpty() ||
            leadRetention.eligibleGamesAt10 > 0 ||
            unspentGold.perMatch.isNotEmpty() ||
            unspentGold.eligibleGames > 0 ||
            deathCost.bountyOnPlayerDeaths.eligibleTimelineGames > 0 ||
            deathCost.perMatch.any { it.hasTimeline } ||
            teamObjectives.tower.timelineEligibleGames > 0 ||
            teamObjectives.dragon.timelineEligibleGames > 0 ||
            teamObjectives.baron.timelineEligibleGames > 0 ||
            teamObjectives.riftHerald.timelineEligibleGames > 0 ||
            teamObjectives.horde.timelineEligibleGames > 0
    }

    private fun mergeDeathCostPreservingTimelineEvidence(
        existing: DeathCostStatsDto,
        matchOnlyRecomputed: DeathCostStatsDto
    ): DeathCostStatsDto {
        val existingTimelineByMatchId = existing.perMatch
            .filter { it.hasTimeline }
            .associateBy { it.matchId }
        val mergedPerMatch = matchOnlyRecomputed.perMatch.map { recomputedRow ->
            val prev = existingTimelineByMatchId[recomputedRow.matchId]
            if (prev != null) {
                recomputedRow.copy(
                    hasTimeline = true,
                    recordedDeathsCount = prev.recordedDeathsCount,
                    totalBaseKillBountyGold = prev.totalBaseKillBountyGold,
                    totalShutdownBountyGold = prev.totalShutdownBountyGold,
                    totalCombinedBountyGold = prev.totalCombinedBountyGold,
                    recordedDeaths = prev.recordedDeaths
                )
            } else {
                recomputedRow
            }
        }
        return matchOnlyRecomputed.copy(
            bountyOnPlayerDeaths = existing.bountyOnPlayerDeaths,
            perMatch = mergedPerMatch
        )
    }

    private fun mergeObjectiveSummaryPreservingTimelineEvidence(
        existing: ObjectiveTypeSummaryDto,
        matchOnlyRecomputed: ObjectiveTypeSummaryDto
    ): ObjectiveTypeSummaryDto {
        return matchOnlyRecomputed.copy(
            timelineEligibleGames = existing.timelineEligibleGames,
            timelinePersonalInvolvements = existing.timelinePersonalInvolvements
        )
    }

    private fun mergeTeamObjectivesPreservingTimelineEvidence(
        existing: TeamObjectivesStatsDto,
        matchOnlyRecomputed: TeamObjectivesStatsDto
    ): TeamObjectivesStatsDto {
        return matchOnlyRecomputed.copy(
            tower = mergeObjectiveSummaryPreservingTimelineEvidence(existing.tower, matchOnlyRecomputed.tower),
            dragon = mergeObjectiveSummaryPreservingTimelineEvidence(existing.dragon, matchOnlyRecomputed.dragon),
            baron = mergeObjectiveSummaryPreservingTimelineEvidence(existing.baron, matchOnlyRecomputed.baron),
            riftHerald = mergeObjectiveSummaryPreservingTimelineEvidence(existing.riftHerald, matchOnlyRecomputed.riftHerald),
            horde = mergeObjectiveSummaryPreservingTimelineEvidence(existing.horde, matchOnlyRecomputed.horde)
        )
    }

    private fun mergeBreakdownSlicePreservingTimelineEvidence(
        existing: ImprovementStatsBreakdownDto?,
        matchOnlyRecomputed: ImprovementStatsBreakdownDto
    ): ImprovementStatsBreakdownDto {
        if (existing == null) return matchOnlyRecomputed
        val sliceHasTimeline = hasTimelineEvidenceInSlice(
            totalGamesConsidered = existing.totalGamesConsidered,
            excludedMissingTimelineGames = existing.excludedMissingTimelineGames,
            phaseFarming = existing.phaseFarming,
            leadRetention = existing.leadRetention,
            deathCost = existing.deathCost,
            unspentGold = existing.unspentGold,
            teamObjectives = existing.teamObjectives
        )
        if (!sliceHasTimeline) return matchOnlyRecomputed
        if (existing.totalGamesConsidered != matchOnlyRecomputed.totalGamesConsidered ||
            existing.excludedInvalidDurationGames != matchOnlyRecomputed.excludedInvalidDurationGames
        ) {
            return existing
        }
        return matchOnlyRecomputed.copy(
            excludedMissingTimelineGames = existing.excludedMissingTimelineGames,
            phaseFarming = existing.phaseFarming,
            leadRetention = existing.leadRetention,
            deathCost = mergeDeathCostPreservingTimelineEvidence(existing.deathCost, matchOnlyRecomputed.deathCost),
            unspentGold = existing.unspentGold,
            teamObjectives = mergeTeamObjectivesPreservingTimelineEvidence(existing.teamObjectives, matchOnlyRecomputed.teamObjectives)
        )
    }

    /**
     * Preserves all existing timeline-derived evidence (`phaseFarming`, `leadRetention`, `unspentGold`,
     * `deathCost` death bounties, `teamObjectives` timeline involvements, and `byChampion`/`byRole` breakdowns)
     * whenever a cached `SummonerProfileDto` has in-place `MatchDto` upgrades without raw timelines in hand.
     */
    internal fun preserveTimelineEvidenceInImprovementStats(
        existing: ImprovementStatsDto?,
        matchOnlyRecomputed: ImprovementStatsDto
    ): ImprovementStatsDto {
        if (existing == null) return matchOnlyRecomputed
        val topHasTimeline = hasTimelineEvidenceInSlice(
            totalGamesConsidered = existing.totalGamesConsidered,
            excludedMissingTimelineGames = existing.excludedMissingTimelineGames,
            phaseFarming = existing.phaseFarming,
            leadRetention = existing.leadRetention,
            deathCost = existing.deathCost,
            unspentGold = existing.unspentGold,
            teamObjectives = existing.teamObjectives
        ) || existing.byChampion.values.any {
            hasTimelineEvidenceInSlice(
                it.totalGamesConsidered,
                it.excludedMissingTimelineGames,
                it.phaseFarming,
                it.leadRetention,
                it.deathCost,
                it.unspentGold,
                it.teamObjectives
            )
        } || existing.byRole.values.any {
            hasTimelineEvidenceInSlice(
                it.totalGamesConsidered,
                it.excludedMissingTimelineGames,
                it.phaseFarming,
                it.leadRetention,
                it.deathCost,
                it.unspentGold,
                it.teamObjectives
            )
        }
        if (!topHasTimeline) return matchOnlyRecomputed
        if (existing.totalGamesConsidered != matchOnlyRecomputed.totalGamesConsidered ||
            existing.excludedInvalidDurationGames != matchOnlyRecomputed.excludedInvalidDurationGames
        ) {
            return existing
        }
        val mergedByChampion = matchOnlyRecomputed.byChampion.mapValues { (champ, slice) ->
            mergeBreakdownSlicePreservingTimelineEvidence(existing.byChampion[champ], slice)
        }
        val mergedByRole = matchOnlyRecomputed.byRole.mapValues { (roleKey, slice) ->
            mergeBreakdownSlicePreservingTimelineEvidence(existing.byRole[roleKey], slice)
        }
        return matchOnlyRecomputed.copy(
            excludedMissingTimelineGames = existing.excludedMissingTimelineGames,
            phaseFarming = existing.phaseFarming,
            leadRetention = existing.leadRetention,
            deathCost = mergeDeathCostPreservingTimelineEvidence(existing.deathCost, matchOnlyRecomputed.deathCost),
            unspentGold = existing.unspentGold,
            teamObjectives = mergeTeamObjectivesPreservingTimelineEvidence(existing.teamObjectives, matchOnlyRecomputed.teamObjectives),
            byChampion = mergedByChampion,
            byRole = mergedByRole
        )
    }

    /**
     * Safely syncs refreshed `MatchDto` entries into a cached `SummonerProfileDto.recentMatches`:
     * - Acquires short non-blocking profile lock (`setIfAbsent`),
     * - Reads versioned `SummonerProfileDto` + requires known positive remaining TTL (fails closed otherwise),
     * - Preserves newer `lastRefreshed` / `overallStats` / `allMatchIds` AND preserves all existing timeline
     *   evidence inside `improvementStats`, and
     * - Commits strictly via atomic `compareAndSetPreservingTtl` so concurrent writers and expired keys are never
     *   overwritten or resurrected and profile TTL is never reset to 14d.
     */
    private fun syncEmbeddedProfileRecentMatchesIfSafe(
        puuid: String,
        region: String,
        refreshedById: Map<String, MatchDto>
    ) {
        if (refreshedById.isEmpty()) return
        val normalizedRegion = region.trim().lowercase()
        val lockKey = getLockKey(puuid, normalizedRegion)
        if (!redisCacheService.setIfAbsent(lockKey, "locked", Duration.ofSeconds(10))) {
            return
        }
        try {
            val profileKey = getProfileCacheKey(puuid, normalizedRegion)
            val profileVersioned = redisCacheService.getVersioned(profileKey, SummonerProfileDto::class.java) ?: return
            val currentProfile = profileVersioned.value
            val existingRecent = currentProfile.recentMatches ?: return
            var changed = false
            val mergedRecent = existingRecent.map { existing ->
                val mid = existing.metadata?.matchId?.trim()
                val replacement = if (mid != null) refreshedById[mid] else null
                if (replacement != null && (existing.dtoSchemaVersion ?: 0) < (replacement.dtoSchemaVersion ?: 0)) {
                    changed = true
                    replacement
                } else {
                    existing
                }
            }
            if (!changed) return

            val knownProfileTtl = redisCacheService.getRemainingTtl(profileKey)
                ?.takeIf { !it.isZero && !it.isNegative }
            if (knownProfileTtl == null) {
                legacyRoleQuestBackfillSkippedCasOrTtlCounter.incrementAndGet()
                return
            }

            val matchOnlyImp = timelineAnalysisService.computeImprovementStats(
                timelines = emptyList(),
                puuid = puuid,
                allMatches = mergedRecent
            )
            val preservedImp = preserveTimelineEvidenceInImprovementStats(
                existing = currentProfile.improvementStats,
                matchOnlyRecomputed = matchOnlyImp
            )
            val updatedProfile = currentProfile.copy(
                recentMatches = mergedRecent,
                improvementStats = preservedImp
            )
            val casCommitted = redisCacheService.compareAndSetPreservingTtl(
                key = profileKey,
                expectedRawPayload = profileVersioned.rawPayload,
                newValue = updatedProfile
            )
            if (casCommitted) {
                timelineService?.invalidatePlayerPreparedCache(normalizedRegion, puuid)
            } else {
                legacyRoleQuestBackfillSkippedCasOrTtlCounter.incrementAndGet()
            }
        } finally {
            redisCacheService.delete(lockKey)
        }
    }

    /**
     * A cached profile is ready for immediate cache-hit response
     * when its full-season `overallStats`, `improvementStats`, and enriched `recentMatches` are present.
     */
    internal fun isProfileReadyForImmediateServe(cached: SummonerProfileDto?): Boolean {
        if (cached == null) return false
        if (cached.overallStats == null || cached.improvementStats == null) return false
        val recent = cached.recentMatches
        if (cached.allMatchIds.isNotEmpty() && recent.isNullOrEmpty()) return false
        return recent?.none { needsMatchBackfill(it) } ?: true
    }

    internal fun isProfileWithinFreshnessWindow(
        cached: SummonerProfileDto?,
        now: Instant,
        window: Duration = PROFILE_FRESHNESS_WINDOW
    ): Boolean {
        val refreshedAt = cached?.lastRefreshed ?: return false
        return !refreshedAt.isBefore(now.minus(window))
    }

    private fun normalizeRiotIdKey(region: String, summonerName: String, tagLine: String): String {
        return "${region.lowercase().trim()}|${summonerName.trim().lowercase()}|${tagLine.trim().lowercase()}"
    }

    /**
     * Records an `Account-V1`-authenticated `(region, name, tag) -> (puuid, ownerVerifiedAtMs)` mapping under a
     * strict atomic lock (`size <= 512`), purging any older Riot-ID alias on the same regional shard for [verifiedPuuid].
     * Never called on unauthenticated cache hits or PUUID-only refreshes.
     */
    internal fun recordVerifiedRiotIdOwner(
        region: String,
        queriedName: String?,
        queriedTag: String?,
        canonicalName: String?,
        canonicalTag: String?,
        verifiedPuuid: String?
    ) {
        val cleanPuuid = verifiedPuuid?.trim()?.takeIf { it.isNotBlank() } ?: return
        val candidatePairs = LinkedHashSet<Pair<String, String>>()
        val qName = queriedName?.trim().orEmpty()
        val qTag = queriedTag?.trim().orEmpty()
        if (qName.isNotBlank() && qTag.isNotBlank()) {
            candidatePairs.add(qName to qTag)
        }
        val cName = canonicalName?.trim().orEmpty()
        val cTag = canonicalTag?.trim().orEmpty()
        if (cName.isNotBlank() && cTag.isNotBlank()) {
            candidatePairs.add(cName to cTag)
        }
        if (candidatePairs.isEmpty()) return

        val normalizedRegionPrefix = "${region.lowercase().trim()}|"
        val validKeys = candidatePairs.map { (n, t) -> normalizeRiotIdKey(region, n, t) }.toHashSet()
        val verifiedNowMs = timeProvider.now()

        synchronized(riotIdIndexLock) {
            val iter = riotIdToPuuidIndex.entries.iterator()
            while (iter.hasNext()) {
                val existing = iter.next()
                if (existing.key !in validKeys &&
                    existing.key.startsWith(normalizedRegionPrefix) &&
                    existing.value.puuid == cleanPuuid
                ) {
                    iter.remove()
                }
            }
            for (key in validKeys) {
                riotIdToPuuidIndex.remove(key)
                while (riotIdToPuuidIndex.size >= MAX_RIOT_ID_INDEX_ENTRIES) {
                    val eldestKey = riotIdToPuuidIndex.entries.firstOrNull()?.key ?: break
                    riotIdToPuuidIndex.remove(eldestKey)
                }
                riotIdToPuuidIndex[key] = RiotIdMappingEntry(
                    puuid = cleanPuuid,
                    ownerVerifiedAtMs = verifiedNowMs
                )
            }
        }
    }

    internal fun reconcileVerifiedRiotIdOwner(region: String, summonerName: String, tagLine: String, verifiedPuuid: String) {
        val key = normalizeRiotIdKey(region, summonerName, tagLine)
        synchronized(riotIdIndexLock) {
            val existing = riotIdToPuuidIndex[key]
            if (existing != null && existing.puuid != verifiedPuuid) {
                riotIdToPuuidIndex.remove(key)
            }
        }
    }

    internal fun evictRiotIdMapping(region: String, summonerName: String, tagLine: String, expectedPuuid: String? = null) {
        val key = normalizeRiotIdKey(region, summonerName, tagLine)
        synchronized(riotIdIndexLock) {
            if (expectedPuuid == null) {
                riotIdToPuuidIndex.remove(key)
            } else if (riotIdToPuuidIndex[key]?.puuid == expectedPuuid) {
                riotIdToPuuidIndex.remove(key)
            }
        }
    }

    internal fun resolveKnownPuuidForRiotId(region: String, summonerName: String, tagLine: String): String? {
        val trimmedName = summonerName.trim()
        val trimmedTag = tagLine.trim()
        if (trimmedName.isEmpty() || trimmedTag.isEmpty()) return null
        val key = normalizeRiotIdKey(region, trimmedName, trimmedTag)
        val entry = synchronized(riotIdIndexLock) { riotIdToPuuidIndex[key] } ?: return null
        val ageMs = timeProvider.now() - entry.ownerVerifiedAtMs
        if (ageMs < 0L || ageMs >= MAX_UNVERIFIED_OWNER_SWR_AGE.toMillis()) {
            evictRiotIdMapping(region, trimmedName, trimmedTag, entry.puuid)
            return null
        }
        return entry.puuid
    }

    internal fun preseedRiotIdMappings(region: String, entries: List<Triple<String, String, String>>) {
        if (entries.isEmpty()) return
        val nowMs = timeProvider.now()
        synchronized(riotIdIndexLock) {
            for ((rawName, rawTag, rawPuuid) in entries) {
                val cleanName = rawName.trim()
                val cleanTag = rawTag.trim()
                val cleanPuuid = rawPuuid.trim()
                if (cleanName.isEmpty() || cleanTag.isEmpty() || cleanPuuid.isEmpty()) continue
                val key = normalizeRiotIdKey(region, cleanName, cleanTag)
                val existing = riotIdToPuuidIndex[key]
                if (existing != null && existing.puuid == cleanPuuid && (nowMs - existing.ownerVerifiedAtMs) < MAX_UNVERIFIED_OWNER_SWR_AGE.toMillis()) {
                    continue
                }
                riotIdToPuuidIndex.remove(key)
                while (riotIdToPuuidIndex.size >= MAX_RIOT_ID_INDEX_ENTRIES) {
                    val eldestKey = riotIdToPuuidIndex.entries.firstOrNull()?.key ?: break
                    riotIdToPuuidIndex.remove(eldestKey)
                }
                riotIdToPuuidIndex[key] = RiotIdMappingEntry(puuid = cleanPuuid, ownerVerifiedAtMs = nowMs)
            }
        }
    }

    private fun evictAllRiotIdMappingsForPuuid(region: String, puuid: String) {
        val normalizedRegionPrefix = "${region.lowercase().trim()}|"
        synchronized(riotIdIndexLock) {
            val iter = riotIdToPuuidIndex.entries.iterator()
            while (iter.hasNext()) {
                val existing = iter.next()
                if (existing.key.startsWith(normalizedRegionPrefix) && existing.value.puuid == puuid) {
                    iter.remove()
                }
            }
        }
    }

    internal fun getRiotIdOwnerVerifiedAtMsForTest(region: String, summonerName: String, tagLine: String): Long? {
        val key = normalizeRiotIdKey(region, summonerName, tagLine)
        return synchronized(riotIdIndexLock) {
            riotIdToPuuidIndex[key]?.ownerVerifiedAtMs
        }
    }

    fun findCachedPuuidByRiotId(region: String, summonerName: String, tagLine: String): String? {
        val trimmedName = summonerName.trim()
        val trimmedTag = tagLine.trim()
        if (trimmedName.isEmpty() || trimmedTag.isEmpty()) return null
        val key = normalizeRiotIdKey(region, trimmedName, trimmedTag)
        return synchronized(riotIdIndexLock) {
            riotIdToPuuidIndex[key]?.puuid
        }
    }

    private fun cacheMatchesBatch(entries: Map<String, MatchDto>, expiration: Duration) {
        if (entries.isEmpty()) return
        if (redisCacheService.canPipelineBatchWrites()) {
            redisCacheService.setAll(entries, expiration)
        } else {
            for ((key, match) in entries) {
                redisCacheService.set(key, match, expiration)
            }
        }
    }

    /**
     * Resolves an immediately-servable cached profile by normalized `(region, summonerName, tagLine)` without
     * blocking on `account-v1-by-riot-id`, subject to bounded `Account-V1` owner verification age (`< 30m`):
     * - Cache hits NEVER bump `ownerVerifiedAtMs` (only live `Account-V1` calls advance owner authentication).
     * - If `ownerAgeMs >= MAX_UNVERIFIED_OWNER_SWR_AGE` (`30m`), returns `served = false` so the caller performs
     *   synchronous `getAccountByRiotId` owner re-authentication.
     * - Fresh (`<5m`, `explicitRefresh = false`, `ownerAgeMs < 30m`): served immediately with **0** Riot API calls.
     * - Stale (`>=5m`, `explicitRefresh = false`, `ownerAgeMs < 30m`): explicit bounded SWR tradeoff — serves cached
     *   profile once with **0** foreground Riot API calls while scheduling a cooldown-guarded `LOW`-priority
     *   background refresh that re-authenticates Riot ID ownership via `Account-V1` and evicts on mismatch/404.
     * - Explicit refresh within `60s` cooldown (`explicitRefresh = true`, `ownerAgeMs < 30m`): **0** Riot API calls.
     */
    fun resolveImmediateCachedProfileByRiotId(
        region: String,
        summonerName: String,
        tagLine: String,
        explicitRefresh: Boolean = false
    ): ImmediateProfileLookupResult {
        val trimmedName = summonerName.trim()
        val trimmedTag = tagLine.trim()
        if (trimmedName.isEmpty() || trimmedTag.isEmpty()) {
            return ImmediateProfileLookupResult(served = false)
        }
        val key = normalizeRiotIdKey(region, trimmedName, trimmedTag)
        val entry = synchronized(riotIdIndexLock) { riotIdToPuuidIndex[key] }
            ?: return ImmediateProfileLookupResult(served = false)

        val nowMs = timeProvider.now()
        val ownerAgeMs = nowMs - entry.ownerVerifiedAtMs
        if (ownerAgeMs < 0L || ownerAgeMs >= MAX_UNVERIFIED_OWNER_SWR_AGE.toMillis()) {
            evictRiotIdMapping(region, trimmedName, trimmedTag, entry.puuid)
            return ImmediateProfileLookupResult(served = false)
        }

        val cacheKey = getProfileCacheKey(entry.puuid, region)
        val cachedProfile = redisCacheService.get(cacheKey, SummonerProfileDto::class.java)
        if (cachedProfile == null || !isProfileReadyForImmediateServe(cachedProfile)) {
            return ImmediateProfileLookupResult(served = false)
        }
        if (cachedProfile.puuid != entry.puuid ||
            !cachedProfile.gameName.orEmpty().trim().equals(trimmedName, ignoreCase = true) ||
            !cachedProfile.tagLine.orEmpty().trim().equals(trimmedTag, ignoreCase = true)
        ) {
            evictRiotIdMapping(region, trimmedName, trimmedTag, entry.puuid)
            return ImmediateProfileLookupResult(served = false)
        }

        val now = Instant.ofEpochMilli(nowMs)
        if (explicitRefresh) {
            if (isProfileWithinFreshnessWindow(cachedProfile, now, EXPLICIT_REFRESH_MIN_COOLDOWN)) {
                logger.info("Explicit refresh requested within 60s cooldown for $summonerName#$tagLine ($region); serving fresh cached profile with zero Riot calls.")
                return ImmediateProfileLookupResult(served = true, profile = cachedProfile)
            }
            return ImmediateProfileLookupResult(served = false)
        }

        if (isProfileWithinFreshnessWindow(cachedProfile, now, PROFILE_FRESHNESS_WINDOW)) {
            logger.info("Fresh Riot-ID cache hit for $summonerName#$tagLine ($region); serving cached profile with zero Riot calls.")
            return ImmediateProfileLookupResult(served = true, profile = cachedProfile)
        }

        logger.info("Stale Riot-ID cache hit for $summonerName#$tagLine ($region); serving cached profile with zero foreground Riot calls and scheduling LOW-priority refresh.")
        triggerBackgroundRefreshIfCooldownAllows(
            puuid = entry.puuid,
            region = region,
            summonerName = cachedProfile.gameName ?: summonerName,
            tagLine = cachedProfile.tagLine ?: tagLine,
            verifyRiotIdOwnership = true
        )
        return ImmediateProfileLookupResult(served = true, profile = cachedProfile)
    }

    /**
     * Retrieves a player's profile with bounded freshness and explicit-refresh semantics:
     * - If a ready cached profile exists and [explicitRefresh] is `false`:
     *   - Within [PROFILE_FRESHNESS_WINDOW] (5m): returns `cachedProfile` immediately with **zero** Riot API calls
     *     and **zero** background refresh tasks.
     *   - Older than [PROFILE_FRESHNESS_WINDOW]: returns `cachedProfile` immediately and triggers at most one
     *     cooldown-guarded background refresh.
     * - If [explicitRefresh] is `true`:
     *   - If refreshed within [EXPLICIT_REFRESH_MIN_COOLDOWN] (60s), returns `cachedProfile` immediately.
     *   - Otherwise performs a single-flight synchronous refresh.
     * - If cache miss or legacy un-enriched cache entry: performs a single-flight synchronous refresh.
     */
    suspend fun getPlayerProfile(
        puuid: String,
        region: String,
        summonerName: String,
        tagLine: String,
        explicitRefresh: Boolean = false,
        progressive: Boolean = false,
        coldLoadAdmission: ColdLoadAdmission = ColdLoadAdmission.UNLIMITED
    ): SummonerProfileDto? {
        val cacheKey = getProfileCacheKey(puuid, region)
        val cachedProfile = redisCacheService.get(cacheKey, SummonerProfileDto::class.java)
        val now = Instant.ofEpochMilli(timeProvider.now())

        if (isProfileReadyForImmediateServe(cachedProfile)) {
            if (explicitRefresh) {
                if (isProfileWithinFreshnessWindow(cachedProfile, now, EXPLICIT_REFRESH_MIN_COOLDOWN)) {
                    logger.info("Explicit refresh requested within 60s cooldown for $summonerName#$tagLine ($region); serving fresh cached profile.")
                    return cachedProfile
                }
                logger.info("Explicit refresh requested for $summonerName#$tagLine ($region); refreshing synchronously.")
                coldLoadAdmission.admit()
                return refreshPlayerProfileInternal(
                    puuid = puuid,
                    region = region,
                    summonerName = summonerName,
                    tagLine = tagLine,
                    requestedPriority = ApiPriority.HIGH,
                    preloadedCacheSnapshot = true to cachedProfile,
                    progressive = progressive
                )
            }

            if (isProfileWithinFreshnessWindow(cachedProfile, now, PROFILE_FRESHNESS_WINDOW)) {
                logger.info("Fresh cache hit for $summonerName#$tagLine ($region); serving cached profile with zero Riot calls.")
                return cachedProfile
            }

            logger.info("Stale cache hit for $summonerName#$tagLine ($region); serving cached profile and checking background refresh cooldown.")
            triggerBackgroundRefreshIfCooldownAllows(puuid, region, summonerName, tagLine)
            return cachedProfile
        }

        coldLoadAdmission.admit()
        return refreshPlayerProfileInternal(
            puuid = puuid,
            region = region,
            summonerName = summonerName,
            tagLine = tagLine,
            requestedPriority = ApiPriority.HIGH,
            preloadedCacheSnapshot = true to cachedProfile,
            progressive = progressive
        )
    }

    /**
     * Triggers an asynchronous background refresh only if:
     * 1. No refresh is currently in flight for `(region, puuid)`, AND
     * 2. Neither the in-process cooldown nor the Redis cooldown key (`cooldown:profile:refresh:{region}:{puuid}`)
     *    was triggered within [PROFILE_FRESHNESS_WINDOW].
     */
    fun triggerBackgroundRefreshIfCooldownAllows(
        puuid: String,
        region: String,
        summonerName: String,
        tagLine: String,
        verifyRiotIdOwnership: Boolean = false
    ): Boolean {
        val flightKey = getFlightKey(puuid, region)
        val existing = inFlightRefreshes[flightKey]
        if (existing != null && existing.deferred.isActive) {
            return false
        }

        val nowMs = timeProvider.now()
        val windowMs = PROFILE_FRESHNESS_WINDOW.toMillis()
        val blockedByLocalCooldown = synchronized(bgRefreshCooldownLock) {
            val prevMs = lastBackgroundRefreshAtMs[flightKey]
            prevMs != null && (nowMs - prevMs) < windowMs
        }
        if (blockedByLocalCooldown) {
            return false
        }

        val cooldownKey = getRefreshCooldownKey(puuid, region)
        val acquiredCooldown = redisCacheService.setIfAbsent(cooldownKey, "COOLDOWN", PROFILE_FRESHNESS_WINDOW)
        if (!acquiredCooldown) {
            return false
        }

        synchronized(bgRefreshCooldownLock) {
            val cutoffMs = nowMs - windowMs
            val iter = lastBackgroundRefreshAtMs.entries.iterator()
            while (iter.hasNext()) {
                if (iter.next().value < cutoffMs) {
                    iter.remove()
                }
            }
            lastBackgroundRefreshAtMs.remove(flightKey)
            while (lastBackgroundRefreshAtMs.size >= MAX_BG_REFRESH_COOLDOWN_ENTRIES) {
                val eldestKey = lastBackgroundRefreshAtMs.entries.firstOrNull()?.key ?: break
                lastBackgroundRefreshAtMs.remove(eldestKey)
            }
            lastBackgroundRefreshAtMs[flightKey] = nowMs
        }
        // Shed before launching (and before the optional Account-V1 ownership check). The cooldown acquired above is
        // deliberately kept, so a shed refresh is not retried on every request for this profile.
        val pressure = refreshMemoryGuard.assess().pressure
        if (pressure != RefreshMemoryPressure.NORMAL) {
            backgroundRefreshesSkippedForMemory.incrementAndGet()
            logger.info("Skipped background profile refresh for {}#{} ({}): memory pressure {}.", summonerName, tagLine, region, pressure)
            return false
        }
        if (backgroundRefreshPermits.availablePermits == 0) {
            backgroundRefreshesSkippedForBudget.incrementAndGet()
            logger.info(
                "Skipped background profile refresh for {}#{} ({}): {} background refreshes already running.",
                summonerName, tagLine, region, maxConcurrentBackgroundRefreshes
            )
            return false
        }
        backgroundRefreshScope.launch {
            try {
                var effectiveName = summonerName
                var effectiveTag = tagLine
                if (verifyRiotIdOwnership) {
                    val accountCheck = kotlinx.coroutines.withContext(
                        RiotApiService.RiotCallPriorityElement(priorityProvider = { ApiPriority.LOW })
                    ) {
                        riotApiService.getAccountByRiotId(summonerName, tagLine, region)
                    }
                    val verifiedPuuid = accountCheck?.puuid?.trim()?.takeIf { it.isNotBlank() }
                    if (verifiedPuuid == null || verifiedPuuid != puuid) {
                        evictRiotIdMapping(region, summonerName, tagLine, puuid)
                        logger.info(
                            "Background Riot-ID ownership changed or missing for {}#{} ({}) (expectedPuuid={}, actualPuuid={}); evicted Riot-ID mapping.",
                            summonerName, tagLine, region, puuid, verifiedPuuid
                        )
                        return@launch
                    }
                    effectiveName = accountCheck.gameName?.takeIf { it.isNotBlank() } ?: summonerName
                    effectiveTag = accountCheck.tagLine?.takeIf { it.isNotBlank() } ?: tagLine
                    recordVerifiedRiotIdOwner(
                        region = region,
                        queriedName = summonerName,
                        queriedTag = tagLine,
                        canonicalName = effectiveName,
                        canonicalTag = effectiveTag,
                        verifiedPuuid = verifiedPuuid
                    )
                }
                refreshPlayerProfileInternal(
                    puuid = puuid,
                    region = region,
                    summonerName = effectiveName,
                    tagLine = effectiveTag,
                    requestedPriority = ApiPriority.LOW
                )
            } catch (e: Exception) {
                logger.warn("Background profile refresh failed for $summonerName#$tagLine ($region): ${e.message}")
            }
        }
        return true
    }

    /**
     * Single-flight profile refresh with duplicate-lock coordination.
     * Concurrent callers in the same JVM share the in-flight [Deferred] instead of timing out after 2.5s
     * and returning `null`.
     */
    suspend fun refreshPlayerProfile(
        puuid: String,
        region: String,
        summonerName: String,
        tagLine: String
    ): SummonerProfileDto? {
        return refreshPlayerProfileInternal(
            puuid = puuid,
            region = region,
            summonerName = summonerName,
            tagLine = tagLine,
            requestedPriority = ApiPriority.HIGH
        )
    }

    /**
     * Waits (bounded by [userRefreshQueueWaitMs]) for one of the [maxConcurrentUserRefreshes] permits.
     * Returns the semaphore the caller must release.
     */
    private suspend fun acquireUserRefreshPermit(
        summonerName: String,
        tagLine: String,
        region: String
    ): kotlinx.coroutines.sync.Semaphore {
        if (userRefreshPermits.tryAcquire()) return userRefreshPermits
        queuedUserRefreshes.incrementAndGet()
        val acquired = try {
            kotlinx.coroutines.withTimeoutOrNull(userRefreshQueueWaitMs) { userRefreshPermits.acquire() } != null
        } finally {
            queuedUserRefreshes.decrementAndGet()
        }
        if (!acquired) {
            userRefreshesRejected.incrementAndGet()
            logger.warn(
                "Rejected profile refresh for {}#{} ({}): no refresh permit within {} ms.",
                summonerName, tagLine, region, userRefreshQueueWaitMs
            )
            throw ProfileRefreshCapacityException(
                REFRESH_CAPACITY_RETRY_AFTER_SECONDS,
                ProfileRefreshCapacityException.Reason.QUEUE_WAIT_ELAPSED
            )
        }
        return userRefreshPermits
    }

    fun getRefreshBudgetTelemetry(): Map<String, Long> = mapOf(
        "backgroundRefreshPermitsAvailable" to backgroundRefreshPermits.availablePermits.toLong(),
        "userRefreshPermitsAvailable" to userRefreshPermits.availablePermits.toLong(),
        "userRefreshesQueued" to queuedUserRefreshes.get().toLong(),
        "backgroundRefreshesSkippedForBudget" to backgroundRefreshesSkippedForBudget.get(),
        "backgroundRefreshesSkippedForMemory" to backgroundRefreshesSkippedForMemory.get(),
        "userRefreshesRejected" to userRefreshesRejected.get()
    )

    private suspend fun refreshPlayerProfileInternal(
        puuid: String,
        region: String,
        summonerName: String,
        tagLine: String,
        requestedPriority: ApiPriority = ApiPriority.HIGH,
        preloadedCacheSnapshot: Pair<Boolean, SummonerProfileDto?>? = null,
        progressive: Boolean = false
    ): SummonerProfileDto? {
        val flightKey = getFlightKey(puuid, region)
        val isUserRefresh = requestedPriority == ApiPriority.HIGH
        // Memory admission is sampled outside the mutex (it reads cgroup files). Joining an in-flight refresh costs
        // no extra memory, so the verdict only applies when this call would start a new refresh.
        val memoryPressure = refreshMemoryGuard.assess().pressure
        val (entry, isLeader) = inFlightMutex.withLock {
            val active = inFlightRefreshes[flightKey]
            if (active != null && active.deferred.isActive) {
                active.activeWaiters.incrementAndGet()
                if (requestedPriority == ApiPriority.HIGH) {
                    active.priorityRef.set(ApiPriority.HIGH)
                    active.promotionSignal.complete(Unit)
                }
                active to false
            } else {
                if (!isUserRefresh) {
                    if (memoryPressure != RefreshMemoryPressure.NORMAL) {
                        backgroundRefreshesSkippedForMemory.incrementAndGet()
                        logger.info(
                            "Skipped background profile refresh for {}#{} ({}): memory pressure {}.",
                            summonerName, tagLine, region, memoryPressure
                        )
                        return null
                    }
                    if (!backgroundRefreshPermits.tryAcquire()) {
                        backgroundRefreshesSkippedForBudget.incrementAndGet()
                        logger.info(
                            "Skipped background profile refresh for {}#{} ({}): {} background refreshes already running.",
                            summonerName, tagLine, region, maxConcurrentBackgroundRefreshes
                        )
                        return null
                    }
                } else {
                    if (memoryPressure == RefreshMemoryPressure.CRITICAL) {
                        userRefreshesRejected.incrementAndGet()
                        logger.warn(
                            "Rejected profile refresh for {}#{} ({}): heap/container memory critical.",
                            summonerName, tagLine, region
                        )
                        throw ProfileRefreshCapacityException(
                            REFRESH_CAPACITY_RETRY_AFTER_SECONDS,
                            ProfileRefreshCapacityException.Reason.MEMORY_CRITICAL
                        )
                    }
                    if (queuedUserRefreshes.get() >= maxQueuedUserRefreshes && userRefreshPermits.availablePermits == 0) {
                        userRefreshesRejected.incrementAndGet()
                        logger.warn(
                            "Rejected profile refresh for {}#{} ({}): {} user refreshes running and {} queued.",
                            summonerName, tagLine, region, maxConcurrentUserRefreshes, queuedUserRefreshes.get()
                        )
                        throw ProfileRefreshCapacityException(
                            REFRESH_CAPACITY_RETRY_AFTER_SECONDS,
                            ProfileRefreshCapacityException.Reason.QUEUE_FULL
                        )
                    }
                }
                val created = InFlightRefreshEntry(
                    deferred = CompletableDeferred(),
                    priorityRef = java.util.concurrent.atomic.AtomicReference(requestedPriority),
                    promotionSignal = CompletableDeferred<Unit>().apply {
                        if (requestedPriority == ApiPriority.HIGH) complete(Unit)
                    },
                    activeWaiters = java.util.concurrent.atomic.AtomicInteger(1),
                    workerJobRef = java.util.concurrent.atomic.AtomicReference(null)
                )
                val workerJob = backgroundRefreshScope.launch(
                    RiotApiService.RiotCallPriorityElement(
                        priorityProvider = { created.priorityRef.get() },
                        promotionSignal = created.promotionSignal
                    )
                ) {
                    // LOW leaders already hold a background permit (tryAcquire above); HIGH leaders wait here.
                    var heldPermit: kotlinx.coroutines.sync.Semaphore? = if (isUserRefresh) null else backgroundRefreshPermits
                    try {
                        if (isUserRefresh) {
                            heldPermit = acquireUserRefreshPermit(summonerName, tagLine, region)
                        }
                        val result = executeLockedRefresh(
                            puuid = puuid,
                            region = region,
                            summonerName = summonerName,
                            tagLine = tagLine,
                            preloadedCacheSnapshot = preloadedCacheSnapshot,
                            progressive = progressive
                        )
                        created.deferred.complete(result)
                    } catch (t: Throwable) {
                        created.deferred.completeExceptionally(t)
                    } finally {
                        heldPermit?.release()
                        inFlightMutex.withLock {
                            if (inFlightRefreshes[flightKey] === created) {
                                inFlightRefreshes.remove(flightKey)
                            }
                        }
                    }
                }
                created.workerJobRef.set(workerJob)
                inFlightRefreshes[flightKey] = created
                created to true
            }
        }

        if (!isLeader) {
            logger.info("Joining in-flight profile refresh for $summonerName#$tagLine ($region) (priority={})", requestedPriority)
        }

        val result = try {
            entry.deferred.await()
        } finally {
            val remaining = entry.activeWaiters.decrementAndGet()
            if (remaining <= 0 && !entry.deferred.isCompleted) {
                entry.workerJobRef.get()?.cancel()
            }
        }

        if (isLeader && result != null && result.seasonBackfillPending) {
            backgroundRefreshScope.launch {
                try {
                    refreshPlayerProfileInternal(
                        puuid = puuid,
                        region = region,
                        summonerName = summonerName,
                        tagLine = tagLine,
                        requestedPriority = ApiPriority.LOW,
                        preloadedCacheSnapshot = null,
                        progressive = false
                    )
                } catch (e: Exception) {
                    logger.warn("Background progressive season backfill failed for {}#{} ({}): {}", summonerName, tagLine, region, e.message)
                }
            }
        }

        return result
    }

    private suspend fun executeLockedRefresh(
        puuid: String,
        region: String,
        summonerName: String,
        tagLine: String,
        preloadedCacheSnapshot: Pair<Boolean, SummonerProfileDto?>? = null,
        progressive: Boolean = false
    ): SummonerProfileDto? = coroutineScope {
        val cacheKey = getProfileCacheKey(puuid, region)
        val lockKey = getLockKey(puuid, region)
        val waitStart = Instant.ofEpochMilli(timeProvider.now())

        var ownsLock = redisCacheService.setIfAbsent(lockKey, "LOCKED", PROFILE_LOCK_TTL)
        var waitedForExternalLock = false

        if (!ownsLock) {
            waitedForExternalLock = true
            logger.info("Profile refresh lock held externally for $summonerName#$tagLine ($region). Waiting up to ${lockMaxPollAttempts * lockPollIntervalMs}ms.")
            val immediateCached = redisCacheService.get(cacheKey, SummonerProfileDto::class.java)
            if (isProfileReadyForImmediateServe(immediateCached)) {
                return@coroutineScope immediateCached
            }

            repeat(lockMaxPollAttempts) {
                val cached = redisCacheService.get(cacheKey, SummonerProfileDto::class.java)
                if (cached != null && (
                        cached.lastRefreshed?.isAfter(waitStart.minusSeconds(10)) == true ||
                            isProfileReadyForImmediateServe(cached)
                        )
                ) {
                    logger.info("Cache populated during lock wait for $summonerName#$tagLine ($region)")
                    return@coroutineScope cached
                }
                delay(lockPollIntervalMs)
            }

            val afterWaitCached = redisCacheService.get(cacheKey, SummonerProfileDto::class.java)
            if (afterWaitCached != null) {
                return@coroutineScope afterWaitCached
            }

            // Never bypass a still-held cross-instance lock! Only proceed if the previous lock expired
            // AND this caller successfully acquires the lock.
            ownsLock = redisCacheService.setIfAbsent(lockKey, "LOCKED", PROFILE_LOCK_TTL)
            if (!ownsLock) {
                logger.warn("Cross-instance lock still held after wait for $summonerName#$tagLine ($region); refusing to bypass lock or duplicate cold refresh.")
                return@coroutineScope redisCacheService.get(cacheKey, SummonerProfileDto::class.java)
            }

            val postAcquireCached = redisCacheService.get(cacheKey, SummonerProfileDto::class.java)
            if (postAcquireCached != null) {
                redisCacheService.delete(lockKey)
                ownsLock = false
                return@coroutineScope postAcquireCached
            }
            logger.warn("Previous lock expired with empty cache for $summonerName#$tagLine ($region); acquired lock and proceeding with fallback refresh.")
        }

        try {
            val refreshStartMs = timeProvider.now()
            val normalizedRegion = region.lowercase().trim()
            val cachedProfile = if (!waitedForExternalLock && preloadedCacheSnapshot?.first == true) {
                preloadedCacheSnapshot.second
            } else {
                redisCacheService.get(cacheKey, SummonerProfileDto::class.java)
            }

            if (cachedProfile != null) {
                logger.info("Refreshing cached profile for $summonerName#$tagLine ($region)")
            } else {
                logger.info("Cache miss for $summonerName#$tagLine ($region) - Fetching from API")
            }

            // Calculate current season year & Start of Year (Jan 1st 00:00 UTC) from timeProvider for deterministic rollover
            val currentYear = Instant.ofEpochMilli(refreshStartMs).atZone(java.time.ZoneOffset.UTC).year
            val startOfYear = java.time.Year.of(currentYear).atDay(1).atStartOfDay(java.time.ZoneOffset.UTC).toEpochSecond()
            val startOfYearMs = startOfYear * 1000L

            val loadedDurable = loadValidDurableSeasonState(normalizedRegion, puuid, currentYear)
            val durableState = loadedDurable?.state
            val isProgressiveColdFastPath = progressive && cachedProfile == null && durableState == null
            val recentMatchesComplete = cachedProfile?.recentMatches?.none { needsMatchBackfill(it) } ?: true
            val redisSeasonKey = "$normalizedRegion|$puuid|$currentYear"

            // Build incremental match-ID pagination anchor ONLY when prior seasonal history is proven complete
            // (or cleanly at the 2,100-match cap) with zero unresolved pending gaps — never from a partial ledger.
            val matchIdsAnchor = when {
                playerSeasonStatsRepository != null -> {
                    if (durableState != null &&
                        durableState.pendingMatchIds.isEmpty() &&
                        durableState.processedMatchIds.isNotEmpty() &&
                        (durableState.historyComplete ||
                            (durableState.historyCapped &&
                                durableState.processedMatchIds.size >= DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS))
                    ) {
                        RiotApiService.MatchIdsIncrementalAnchor(
                            knownOrderedSeasonalIds = durableState.processedMatchIds,
                            knownExcludedIds = durableState.excludedMatchIds.toHashSet(),
                            priorHistoryCapped = durableState.historyCapped
                        )
                    } else {
                        null
                    }
                }
                else -> {
                    val marker = synchronized(verifiedRedisOnlyLock) {
                        verifiedCompleteRedisOnlySeasons[redisSeasonKey]
                    }
                    if (marker != null &&
                        marker.seasonYear == currentYear &&
                        cachedProfile != null &&
                        cachedProfile.allMatchIds.size == marker.matchCount &&
                        cachedProfile.allMatchIds.isNotEmpty() &&
                        cachedProfile.allMatchIds.first() == marker.headMatchId &&
                        cachedProfile.allMatchIds.last() == marker.tailMatchId &&
                        cachedProfile.overallStats != null &&
                        cachedProfile.totalMatches == cachedProfile.allMatchIds.size &&
                        recentMatchesComplete &&
                        computeMatchIdsRollingHash(cachedProfile.allMatchIds) == marker.idsRollingHash
                    ) {
                        RiotApiService.MatchIdsIncrementalAnchor(
                            knownOrderedSeasonalIds = cachedProfile.allMatchIds,
                            knownExcludedIds = marker.boundedExcludedIds,
                            priorHistoryCapped = marker.historyCapped
                        )
                    } else {
                        null
                    }
                }
            }

            suspend fun fetchSeasonalMatchIdsOutcome(): RiotApiService.MatchIdsPaginationOutcome {
                if (isProgressiveColdFastPath) {
                    val firstPage = riotApiService.getMatchIdsByPuuid(
                        puuid = puuid,
                        region = region,
                        queueId = 420,
                        startTime = startOfYear,
                        endTime = null,
                        count = RECENT_MATCHES_LIMIT,
                        start = 0
                    )
                    return if (firstPage == null) {
                        RiotApiService.MatchIdsPaginationOutcome(
                            matchIds = emptyList(),
                            pagesFetched = 0,
                            exhaustedCleanly = false,
                            stoppedOnPageFailure = true,
                            hitSafetyCap = false
                        )
                    } else {
                        RiotApiService.MatchIdsPaginationOutcome(
                            matchIds = firstPage,
                            pagesFetched = 1,
                            exhaustedCleanly = firstPage.size < RECENT_MATCHES_LIMIT,
                            stoppedOnPageFailure = false,
                            hitSafetyCap = false
                        )
                    }
                }
                return if (matchIdsAnchor != null) {
                    kotlinx.coroutines.withContext(RiotApiService.MatchIdsIncrementalAnchorElement(matchIdsAnchor)) {
                        riotApiService.fetchMatchIdsWithOutcomeSince(puuid, region, startOfYear)
                    }
                } else {
                    riotApiService.fetchMatchIdsWithOutcomeSince(puuid, region, startOfYear)
                }
            }

            // 1. Verify summoner exists on this regional shard and fetch fresh level, icon, rank, and match IDs.
            // For summoners already verified on this regional shard (cachedProfile or durableState present),
            // overlap Summoner-V4, League-V4, and Match-V5 IDs concurrently to save a full sequential RTT.
            val metaStartMs = timeProvider.now()
            val (freshSummoner, freshRank, paginationOutcome) = if (cachedProfile != null || durableState != null) {
                val summonerDeferred = async { riotApiService.getSummonerByPuuid(puuid, region) }
                val rankDeferred = async { riotApiService.fetchLeagueRank(puuid, region) }
                val matchIdsOutcomeDeferred = async { fetchSeasonalMatchIdsOutcome() }
                val summoner = summonerDeferred.await()
                if (summoner == null) {
                    rankDeferred.cancel()
                    matchIdsOutcomeDeferred.cancel()
                    logger.info("No summoner found on shard $region for $summonerName#$tagLine (puuid=$puuid). Returning null.")
                    if (cachedProfile != null) {
                        redisCacheService.delete(cacheKey)
                    }
                    evictAllRiotIdMappingsForPuuid(region, puuid)
                    return@coroutineScope null
                }
                Triple(summoner, rankDeferred.await(), matchIdsOutcomeDeferred.await())
            } else {
                val summoner = riotApiService.getSummonerByPuuid(puuid, region)
                if (summoner == null) {
                    logger.info("No summoner found on shard $region for $summonerName#$tagLine (puuid=$puuid). Returning null.")
                    evictAllRiotIdMappingsForPuuid(region, puuid)
                    return@coroutineScope null
                }
                val rankDeferred = async { riotApiService.fetchLeagueRank(puuid, region) }
                val matchIdsOutcomeDeferred = async { fetchSeasonalMatchIdsOutcome() }
                Triple(summoner, rankDeferred.await(), matchIdsOutcomeDeferred.await())
            }
            val refreshedLevel = freshSummoner.summonerLevel ?: cachedProfile?.summonerLevel
            val refreshedIconId = freshSummoner.profileIconId ?: cachedProfile?.profileIconId
            val rawAllMatchIds = paginationOutcome.matchIds
            val rawNonBlankIds = rawAllMatchIds
                .asSequence()
                .map { it.trim() }
                .filter { it.isNotBlank() }
                .toList()
            val rawDistinctMatchIds = rawNonBlankIds.distinct()
            val paginationStoppedOnFailure = paginationOutcome.stoppedOnPageFailure
            // Capture pagination safety-cap and truncation evidence BEFORE truncating to MAX_TRACKED_SEASON_MATCH_IDS (2,100).
            val rawFetchHitSafetyLimit = paginationOutcome.hitSafetyCap ||
                rawAllMatchIds.size > DurablePlayerSeasonStatsDto.RIOT_MATCH_IDS_SAFETY_THRESHOLD ||
                rawDistinctMatchIds.size > DurablePlayerSeasonStatsDto.RIOT_MATCH_IDS_SAFETY_THRESHOLD
            val rawFetchTruncatedByLedgerCap = rawDistinctMatchIds.size > DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS
            val paginationExhaustedCleanly = paginationOutcome.exhaustedCleanly &&
                !paginationStoppedOnFailure &&
                !rawFetchHitSafetyLimit &&
                !rawFetchTruncatedByLedgerCap
            val distinctAllMatchIds = rawDistinctMatchIds.take(DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS)
            val metadataAndIdsMs = timeProvider.now() - metaStartMs

            // Never conflate a page-0 match-ID pagination failure (`matchIds == null` at start=0) with an empty season:
            if (paginationStoppedOnFailure && paginationOutcome.pagesFetched == 0 && distinctAllMatchIds.isEmpty()) {
                logger.warn(
                    "Match ID pagination failed on page 0 for {}#{} ({}); refusing to treat failed page as empty season.",
                    summonerName, tagLine, region
                )
                if (cachedProfile != null) {
                    return@coroutineScope cachedProfile
                }
                if (durableState == null || (!durableState.historyComplete && durableState.processedMatchIds.isEmpty())) {
                    return@coroutineScope null
                }
            }

            val candidateWindowIds = if (durableState != null && durableState.hitPreSeasonBoundary && durableState.firstPreSeasonMatchId != null) {
                val boundaryIdx = distinctAllMatchIds.indexOf(durableState.firstPreSeasonMatchId)
                if (boundaryIdx >= 0) distinctAllMatchIds.subList(0, boundaryIdx) else distinctAllMatchIds
            } else {
                distinctAllMatchIds
            }

            // Check whether durable state (if repo is wired) is already complete with zero unfolded or pending match IDs
            val excludedLookupForFastPath = durableState?.excludedMatchIds?.toHashSet() ?: emptySet()
            val durableCompleteAndUpToDate = if (playerSeasonStatsRepository != null) {
                if (durableState == null || !durableState.historyComplete || durableState.pendingMatchIds.isNotEmpty()) {
                    false
                } else {
                    val foldedLookup = durableState.processedMatchIds.toHashSet()
                    candidateWindowIds.all { it in foldedLookup || it in excludedLookupForFastPath } &&
                        cachedProfile?.totalMatches == durableState.overallCounters.totalGames &&
                        cachedProfile.allMatchIds == durableState.processedMatchIds
                }
            } else {
                true
            }

            // Fast-path: if we already have a cached profile, no new or out-of-order/pending matches exist,
            // durable state (when wired) is complete, and all served recentMatches have gameVersion + teams populated,
            // skip re-streaming and re-accumulating all matches from Redis while updating rank, level, and icon.
            val unexcludedCandidateIds = if (excludedLookupForFastPath.isNotEmpty()) {
                candidateWindowIds.filter { it !in excludedLookupForFastPath }
            } else {
                candidateWindowIds
            }
            if (cachedProfile != null && !cachedProfile.seasonBackfillPending && recentMatchesComplete && durableCompleteAndUpToDate && (
                (unexcludedCandidateIds.isEmpty() && cachedProfile.allMatchIds.isEmpty()) ||
                (cachedProfile.allMatchIds.isNotEmpty() &&
                    unexcludedCandidateIds.firstOrNull() == cachedProfile.allMatchIds.first() &&
                    unexcludedCandidateIds.size == cachedProfile.allMatchIds.size &&
                    cachedProfile.overallStats != null)
            )) {
                val (fastRecentMatches, legacyUpdatedCount) = if (legacyRoleQuestBackfillEnabled && !cachedProfile.recentMatches.isNullOrEmpty()) {
                    refreshLegacyRoleQuestMatchesBounded(cachedProfile.recentMatches, normalizedRegion)
                } else {
                    (cachedProfile.recentMatches ?: emptyList()) to 0
                }
                val fastImprovementStats = when {
                    cachedProfile.improvementStats == null ->
                        timelineAnalysisService.computeImprovementStats(emptyList(), puuid, fastRecentMatches)
                    legacyUpdatedCount > 0 -> {
                        val matchOnlyImp = timelineAnalysisService.computeImprovementStats(emptyList(), puuid, fastRecentMatches)
                        preserveTimelineEvidenceInImprovementStats(cachedProfile.improvementStats, matchOnlyImp)
                    }
                    else -> cachedProfile.improvementStats
                }
                val fastUpdatedProfile = cachedProfile.copy(
                    gameName = summonerName,
                    tagLine = tagLine,
                    summonerLevel = refreshedLevel,
                    profileIconId = refreshedIconId,
                    soloQueueRank = freshRank,
                    recentMatches = if (cachedProfile.recentMatches == null && legacyUpdatedCount == 0) null else fastRecentMatches,
                    improvementStats = fastImprovementStats,
                    lastRefreshed = Instant.ofEpochMilli(timeProvider.now())
                )
                redisCacheService.set(cacheKey, fastUpdatedProfile, PROFILE_CACHE_TTL)
                if (legacyUpdatedCount > 0) {
                    timelineService?.invalidatePlayerPreparedCache(normalizedRegion, puuid)
                }
                val totalFastMs = timeProvider.now() - refreshStartMs
                logger.info(
                    "Fast-path refresh for {}#{} ({}): totalMs={}, metadataAndIdsMs={}, totalMatches={} (no new matches since {}).",
                    summonerName, tagLine, region, totalFastMs, metadataAndIdsMs,
                    cachedProfile.totalMatches, cachedProfile.allMatchIds.firstOrNull()
                )
                return@coroutineScope fastUpdatedProfile
            }

            val matchProcessingStartMs = timeProvider.now()
            val matchFetchSemaphore = kotlinx.coroutines.sync.Semaphore(matchFetchConcurrencyPerRefresh)
            val accumulator = MatchStatsAccumulator(puuid)
            val foldedSet = LinkedHashSet<String>()
            val excludedSet = LinkedHashSet<String>()
            val newPendingSet = LinkedHashSet<String>()
            val cappedOutMatchIds = HashSet<String>()
            var hitPreSeasonBoundary = false
            var firstPreSeasonMatchId: String? = null
            var stoppedForMemoryHeadroom = false
            var hitLedgerCapDuringRefresh = false

            if (durableState != null) {
                accumulator.restoreFromAdditiveSnapshots(durableState.overallCounters, durableState.championCounters)
                foldedSet.addAll(durableState.processedMatchIds)
                excludedSet.addAll(durableState.excludedMatchIds)
                hitPreSeasonBoundary = durableState.hitPreSeasonBoundary
                firstPreSeasonMatchId = durableState.firstPreSeasonMatchId
            }

            // Determine which match IDs actually require Redis decode or Riot fetch:
            // - When durableState != null: ONLY unfolded candidate match IDs (not in foldedSet and not in excludedSet)
            //   PLUS any prior unresolved pendingMatchIds (even if absent from the current candidateWindowIds).
            // - When durableState == null: all distinctAllMatchIds in chunks of 50.
            val idsToProcess = if (durableState != null) {
                val combined = LinkedHashSet<String>()
                for (id in candidateWindowIds) {
                    if (id !in foldedSet && id !in excludedSet) {
                        combined.add(id)
                    }
                }
                for (priorPending in durableState.pendingMatchIds) {
                    if (priorPending !in foldedSet && priorPending !in excludedSet) {
                        combined.add(priorPending)
                    }
                }
                combined.toList()
            } else {
                distinctAllMatchIds
            }

            val projectedTop20Set = candidateWindowIds
                .asSequence()
                .filter { it !in excludedSet }
                .take(RECENT_MATCHES_LIMIT)
                .toHashSet()

            val chunks = idsToProcess.chunked(refreshChunkSize)
            var processedCount = 0
            var projectedRecentCount = 0
            var cacheHitsCount = 0
            var missingSeasonFetchCount = 0
            var recent20BackfillCount = 0
            var skippedOlderBackfillCount = 0
            val perDtoBytesCache = java.util.IdentityHashMap<MatchDto, Long>()
            val (initLiveDtos, initLiveBytes) = if (isProgressiveColdFastPath) {
                0 to 0L
            } else {
                measureDistinctLiveMatchDtos(perDtoBytesCache, cachedProfile?.recentMatches)
            }
            var peakLiveMatchDtos = initLiveDtos
            var peakCrossChunkRetainedMatchDtos = initLiveDtos
            var peakLiveMatchJsonBytes = initLiveBytes
            val alreadyFetchedIds = mutableSetOf<String>()
            val resolvedMatchesById = LinkedHashMap<String, MatchDto>()
            val newlyFoldedDeltasInRefresh = ArrayList<SingleMatchAdditiveDelta>()
            val matchesForParticipantIndexing = ArrayList<MatchDto>(MAX_MATCHES_FOR_PARTICIPANT_INDEXING)

            for ((chunkIndex, chunk) in chunks.withIndex()) {
                // Chunk 0 is the user-visible first page, so it only yields to CRITICAL pressure (admission already
                // rejected CRITICAL for new refreshes); every later chunk pauses as soon as headroom is not NORMAL.
                val pauseForMemory = if (chunkIndex == 0) {
                    refreshMemoryGuard.assess().pressure == RefreshMemoryPressure.CRITICAL
                } else {
                    !hasMemoryHeadroomForSeasonBackfill()
                }
                if (pauseForMemory) {
                    stoppedForMemoryHeadroom = true
                    for (remIdx in chunkIndex until chunks.size) {
                        for (remId in chunks[remIdx]) {
                            if (remId !in foldedSet && remId !in excludedSet) {
                                newPendingSet.add(remId)
                            }
                        }
                    }
                    logger.warn(
                        "Paused seasonal backfill for {}#{} ({}) at chunk {}/{} due to memory headroom guard; {} match IDs recorded as pending.",
                        summonerName, tagLine, region, chunkIndex + 1, chunks.size, newPendingSet.size
                    )
                    break
                }

                val redisKeys = chunk.map { getMatchCacheKey(it, region) }
                val cachedMatchesMap = redisCacheService.multiGet(redisKeys, MatchDto::class.java)

                val missingIds = mutableListOf<String>()
                for (id in chunk) {
                    val cached = cachedMatchesMap[getMatchCacheKey(id, region)]
                    val isRecentSlot = if (durableState != null) {
                        id in projectedTop20Set
                    } else {
                        projectedRecentCount < RECENT_MATCHES_LIMIT
                    }
                    if (isMissingForSeasonStats(cached)) {
                        missingIds.add(id)
                        missingSeasonFetchCount++
                        if (durableState == null && projectedRecentCount < RECENT_MATCHES_LIMIT) {
                            projectedRecentCount++
                        }
                    } else {
                        cacheHitsCount++
                        val creation = cached?.info?.gameCreation ?: 0L
                        if (creation >= startOfYearMs) {
                            if (isRecentSlot) {
                                if (durableState == null) projectedRecentCount++
                                if (needsMatchBackfill(cached)) {
                                    missingIds.add(id)
                                    recent20BackfillCount++
                                }
                            } else if (needsMatchBackfill(cached)) {
                                skippedOlderBackfillCount++
                            }
                        }
                    }
                }

                if (missingIds.isNotEmpty()) {
                    alreadyFetchedIds.addAll(missingIds)
                    logger.info(
                        "Chunk {}/{}: Fetching {} matches from API (missing={}, recent20Backfill={}, skippedOlderBackfill={})",
                        processedCount / refreshChunkSize + 1, chunks.size, missingIds.size,
                        missingSeasonFetchCount, recent20BackfillCount, skippedOlderBackfillCount
                    )
                }

                val fetchedMatches = missingIds.map { matchId ->
                    async(start = kotlinx.coroutines.CoroutineStart.UNDISPATCHED) {
                        matchFetchSemaphore.acquire()
                        try {
                            riotApiService.getMatchById(matchId, region)
                        } catch (e: Exception) {
                            null
                        } finally {
                            matchFetchSemaphore.release()
                        }
                    }
                }.awaitAll().filterNotNull()

                val seasonalMatchesToCache = LinkedHashMap<String, MatchDto>(fetchedMatches.size)
                for (match in fetchedMatches) {
                    val creation = match.info?.gameCreation ?: 0
                    val matchId = match.metadata?.matchId
                    if (matchId != null && creation >= startOfYearMs) {
                        seasonalMatchesToCache[getMatchCacheKey(matchId, region)] = match
                    }
                }
                cacheMatchesBatch(seasonalMatchesToCache, MATCH_CACHE_TTL)

                val fetchedById = fetchedMatches.associateBy { it.metadata?.matchId }
                var chunkHitPreSeason = false

                for (id in chunk) {
                    val match = fetchedById[id] ?: cachedMatchesMap[getMatchCacheKey(id, region)]
                    val info = match?.info
                    if (info == null) {
                        newPendingSet.add(id)
                        continue
                    }
                    val creation = info.gameCreation ?: 0L
                    if (creation < startOfYearMs) {
                        hitPreSeasonBoundary = true
                        if (firstPreSeasonMatchId == null) {
                            firstPreSeasonMatchId = id
                        }
                        if (excludedSet.size < DurablePlayerSeasonStatsDto.MAX_EXCLUDED_MATCH_IDS) {
                            excludedSet.add(id)
                        }
                        newPendingSet.remove(id)
                        chunkHitPreSeason = true
                        break
                    }
                    val canonicalId = match.metadata?.matchId?.trim()?.takeIf { it.isNotBlank() } ?: id
                    if ((info.gameDuration ?: 0L) <= 0L) {
                        if (excludedSet.size < DurablePlayerSeasonStatsDto.MAX_EXCLUDED_MATCH_IDS) {
                            excludedSet.add(canonicalId)
                        }
                        newPendingSet.remove(canonicalId)
                        newPendingSet.remove(id)
                        continue
                    }
                    if (canonicalId !in foldedSet) {
                        if (newlyFoldedDeltasInRefresh.size >= DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS) {
                            hitLedgerCapDuringRefresh = true
                            cappedOutMatchIds.add(canonicalId)
                        } else {
                            val delta = accumulator.addMatchAndExtractDelta(canonicalId, match)
                            if (delta != null || (playerSeasonStatsRepository == null && info.participants.isEmpty())) {
                                foldedSet.add(canonicalId)
                                if (delta != null) {
                                    newlyFoldedDeltasInRefresh.add(delta)
                                }
                                newPendingSet.remove(canonicalId)
                                newPendingSet.remove(id)
                                if (matchesForParticipantIndexing.size < MAX_MATCHES_FOR_PARTICIPANT_INDEXING) {
                                    matchesForParticipantIndexing.add(match)
                                }
                            } else {
                                if (excludedSet.size < DurablePlayerSeasonStatsDto.MAX_EXCLUDED_MATCH_IDS) {
                                    excludedSet.add(canonicalId)
                                }
                                newPendingSet.remove(canonicalId)
                                newPendingSet.remove(id)
                            }
                        }
                    }
                    if ((canonicalId in projectedTop20Set || resolvedMatchesById.size < RECENT_MATCHES_LIMIT) &&
                        (resolvedMatchesById.containsKey(canonicalId) || resolvedMatchesById.size < RECENT_MATCHES_LIMIT)
                    ) {
                        resolvedMatchesById[canonicalId] = match
                    }
                }

                if (!isProgressiveColdFastPath) {
                    val (currentLiveDtos, currentLiveBytes) = measureDistinctLiveMatchDtos(
                        perDtoBytesCache,
                        cachedMatchesMap.values,
                        fetchedMatches,
                        fetchedById.values,
                        resolvedMatchesById.values,
                        matchesForParticipantIndexing,
                        cachedProfile?.recentMatches
                    )
                    if (currentLiveDtos > peakLiveMatchDtos) {
                        peakLiveMatchDtos = currentLiveDtos
                    }
                    if (currentLiveBytes > peakLiveMatchJsonBytes) {
                        peakLiveMatchJsonBytes = currentLiveBytes
                    }
                    val (currentCrossChunkDtos, _) = measureDistinctLiveMatchDtos(
                        perDtoBytesCache,
                        resolvedMatchesById.values,
                        matchesForParticipantIndexing,
                        cachedProfile?.recentMatches
                    )
                    if (currentCrossChunkDtos > peakCrossChunkRetainedMatchDtos) {
                        peakCrossChunkRetainedMatchDtos = currentCrossChunkDtos
                    }
                }

                processedCount += chunk.size

                // perDtoBytesCache is keyed by identity and would otherwise keep every MatchDto of every chunk
                // reachable until the refresh ends, defeating chunking. Keep only DTOs that survive the chunk.
                if (perDtoBytesCache.isNotEmpty()) {
                    val retainedDtos = java.util.Collections.newSetFromMap(java.util.IdentityHashMap<MatchDto, Boolean>())
                    retainedDtos.addAll(resolvedMatchesById.values)
                    retainedDtos.addAll(matchesForParticipantIndexing)
                    cachedProfile?.recentMatches?.let { retainedDtos.addAll(it) }
                    perDtoBytesCache.keys.removeIf { it !in retainedDtos }
                }

                if (chunkHitPreSeason) {
                    logger.info("Hit match time boundary (start of year). Stopping fetch early.")
                    break
                }
            }

            if (matchesForParticipantIndexing.isNotEmpty()) {
                indexPlayersFromMatches(matchesForParticipantIndexing, region)
                matchesForParticipantIndexing.clear()
            }

            // Build ordered candidate folded list preserving Riot's newest-first ordering across newly + previously folded IDs
            val effectiveBoundaryIdx = if (hitPreSeasonBoundary && firstPreSeasonMatchId != null) {
                distinctAllMatchIds.indexOf(firstPreSeasonMatchId)
            } else {
                -1
            }
            val effectiveSeasonalWindowIds = if (effectiveBoundaryIdx >= 0) {
                distinctAllMatchIds.subList(0, effectiveBoundaryIdx)
            } else {
                distinctAllMatchIds
            }
            val windowIdSet = effectiveSeasonalWindowIds.toHashSet()
            val allOrderedFoldedIds = ArrayList<String>(foldedSet.size)
            for (id in effectiveSeasonalWindowIds) {
                if (id in foldedSet) {
                    allOrderedFoldedIds.add(id)
                }
            }
            for (id in foldedSet) {
                if (id !in windowIdSet) {
                    allOrderedFoldedIds.add(id)
                }
            }

            // If folding new matches onto a capped player's 2,100-ID ledger pushes total folded IDs past 2,100,
            // slide the 2,100-match moving window forward by evicting the oldest tail match IDs and subtracting
            // their exact SingleMatchAdditiveDelta so newest cards and totals update without counter drift or archive expansion.
            val evictedDeltasInRefresh = ArrayList<SingleMatchAdditiveDelta>()
            if (allOrderedFoldedIds.size > DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS) {
                hitLedgerCapDuringRefresh = true
                val overflowTailIds = allOrderedFoldedIds.drop(DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS)
                val newlyFoldedById = newlyFoldedDeltasInRefresh.associateBy { it.matchId }
                val resolvedEvictionDeltas = LinkedHashMap<String, SingleMatchAdditiveDelta>()
                val missingEvictionIds = ArrayList<String>()

                for (evictId in overflowTailIds) {
                    val inMemoryDelta = newlyFoldedById[evictId]
                        ?: resolvedMatchesById[evictId]?.let { accumulator.extractDelta(evictId, it) }
                    if (inMemoryDelta != null) {
                        resolvedEvictionDeltas[evictId] = inMemoryDelta
                    } else {
                        missingEvictionIds.add(evictId)
                    }
                }

                if (missingEvictionIds.isNotEmpty()) {
                    for (evictChunk in missingEvictionIds.chunked(refreshChunkSize)) {
                        val evictKeys = evictChunk.map { getMatchCacheKey(it, region) }
                        val evictCachedMap = redisCacheService.multiGet(evictKeys, MatchDto::class.java)
                        val toFetchFromRiot = ArrayList<String>()
                        for (evictId in evictChunk) {
                            val cachedMatch = evictCachedMap[getMatchCacheKey(evictId, region)]
                            val delta = cachedMatch?.let { accumulator.extractDelta(evictId, it) }
                            if (delta != null) {
                                resolvedEvictionDeltas[evictId] = delta
                            } else {
                                toFetchFromRiot.add(evictId)
                            }
                        }
                        val evictFetched = if (toFetchFromRiot.isNotEmpty()) {
                            toFetchFromRiot.map { matchId ->
                                async {
                                    matchFetchSemaphore.withPermit {
                                        try {
                                            riotApiService.getMatchById(matchId, region)
                                        } catch (e: Exception) {
                                            null
                                        }
                                    }
                                }
                            }.awaitAll().filterNotNull()
                        } else {
                            emptyList()
                        }
                        val (evictLiveDtos, evictLiveBytes) = measureDistinctLiveMatchDtos(
                            perDtoBytesCache,
                            evictCachedMap.values,
                            evictFetched,
                            resolvedMatchesById.values,
                            matchesForParticipantIndexing,
                            cachedProfile?.recentMatches
                        )
                        if (evictLiveDtos > peakLiveMatchDtos) {
                            peakLiveMatchDtos = evictLiveDtos
                        }
                        if (evictLiveBytes > peakLiveMatchJsonBytes) {
                            peakLiveMatchJsonBytes = evictLiveBytes
                        }
                        for (fetchedMatch in evictFetched) {
                            val mid = fetchedMatch.metadata?.matchId?.trim()?.takeIf { it.isNotBlank() } ?: continue
                            redisCacheService.set(getMatchCacheKey(mid, region), fetchedMatch, MATCH_CACHE_TTL)
                            val delta = accumulator.extractDelta(mid, fetchedMatch)
                            if (delta != null) {
                                resolvedEvictionDeltas[mid] = delta
                            }
                        }
                    }
                }

                for (evictId in overflowTailIds) {
                    val evictDelta = resolvedEvictionDeltas[evictId]
                    if (evictDelta != null) {
                        accumulator.subtractDelta(evictDelta)
                        foldedSet.remove(evictId)
                        newlyFoldedDeltasInRefresh.removeIf { it.matchId == evictId }
                        evictedDeltasInRefresh.add(evictDelta)
                        cappedOutMatchIds.add(evictId)
                    } else if (newlyFoldedDeltasInRefresh.isNotEmpty()) {
                        val rolledBack = newlyFoldedDeltasInRefresh.removeAt(newlyFoldedDeltasInRefresh.lastIndex)
                        accumulator.subtractDelta(rolledBack)
                        foldedSet.remove(rolledBack.matchId)
                        newPendingSet.add(rolledBack.matchId)
                    }
                }
            }

            if (!isProgressiveColdFastPath) {
                lastRefreshPeakRetainedMatchDtos.set(peakLiveMatchDtos)
                lastRefreshPeakCrossChunkRetainedMatchDtos.set(peakCrossChunkRetainedMatchDtos)
                lastRefreshPeakLiveMatchJsonBytes.set(peakLiveMatchJsonBytes)
            }

            val validMatchIds = ArrayList<String>(
                foldedSet.size.coerceAtMost(DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS)
            )
            for (id in allOrderedFoldedIds) {
                if (id in foldedSet && validMatchIds.size < DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS) {
                    validMatchIds.add(id)
                }
            }

            // Carry over ALL unresolved prior pending IDs (including those absent from the current seasonal window)
            if (durableState != null) {
                for (priorPending in durableState.pendingMatchIds) {
                    if (priorPending !in foldedSet && priorPending !in excludedSet && priorPending !in cappedOutMatchIds) {
                        newPendingSet.add(priorPending)
                    }
                }
            }
            for (id in effectiveSeasonalWindowIds) {
                if (id !in foldedSet && id !in excludedSet && id !in cappedOutMatchIds) {
                    newPendingSet.add(id)
                }
            }

            val orderedPendingIds = ArrayList<String>(newPendingSet.size)
            for (id in effectiveSeasonalWindowIds) {
                if (id in newPendingSet && orderedPendingIds.size < DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS) {
                    orderedPendingIds.add(id)
                }
            }
            for (id in newPendingSet) {
                if (id !in windowIdSet && orderedPendingIds.size < DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS) {
                    orderedPendingIds.add(id)
                }
            }

            val paginationCoversSeasonHistory = paginationExhaustedCleanly ||
                hitPreSeasonBoundary ||
                (durableState?.historyComplete == true &&
                    effectiveSeasonalWindowIds.any { it in durableState.processedMatchIds || it in durableState.excludedMatchIds })
            val isHistoryCapped = (durableState?.historyCapped == true) ||
                hitLedgerCapDuringRefresh ||
                rawFetchTruncatedByLedgerCap ||
                (!hitPreSeasonBoundary && rawFetchHitSafetyLimit)
            val isHistoryComplete = !isHistoryCapped &&
                paginationCoversSeasonHistory &&
                orderedPendingIds.isEmpty() &&
                !stoppedForMemoryHeadroom &&
                effectiveSeasonalWindowIds.all { it in foldedSet || it in excludedSet }

            // Persist durable state BEFORE writing Redis profile so durability failure is never hidden
            // and Redis profile always uses the committed merged DB state.
            val committedDurableState = if (playerSeasonStatsRepository != null && !isProgressiveColdFastPath) {
                val (overallSnap, champSnaps) = accumulator.toAdditiveSnapshots()
                val newDurableDto = DurablePlayerSeasonStatsDto(
                    schemaVersion = DurablePlayerSeasonStatsDto.CURRENT_SCHEMA_VERSION,
                    region = normalizedRegion,
                    puuid = puuid,
                    seasonYear = currentYear,
                    queueId = 420,
                    processedMatchIds = validMatchIds,
                    pendingMatchIds = orderedPendingIds,
                    excludedMatchIds = excludedSet.take(DurablePlayerSeasonStatsDto.MAX_EXCLUDED_MATCH_IDS),
                    hitPreSeasonBoundary = hitPreSeasonBoundary,
                    firstPreSeasonMatchId = firstPreSeasonMatchId,
                    historyCapped = isHistoryCapped,
                    historyComplete = isHistoryComplete,
                    overallCounters = overallSnap,
                    championCounters = champSnaps,
                    updatedAtEpochMilli = timeProvider.now()
                )
                persistDurableSeasonState(
                    state = newDurableDto,
                    expectedPreviousVersion = loadedDurable?.entityVersion,
                    isFullRebuild = durableState == null,
                    newlyFoldedDeltas = newlyFoldedDeltasInRefresh,
                    evictedDeltas = evictedDeltasInRefresh,
                    effectiveSeasonalWindowIds = effectiveSeasonalWindowIds,
                    rawFetchHitSafetyLimit = rawFetchHitSafetyLimit,
                    rawFetchTruncatedByLedgerCap = rawFetchTruncatedByLedgerCap,
                    paginationExhaustedCleanly = paginationExhaustedCleanly,
                    stoppedForMemoryHeadroom = stoppedForMemoryHeadroom
                )
            } else {
                null
            }

            val finalValidMatchIds = committedDurableState?.processedMatchIds ?: validMatchIds
            val finalAccumulator = if (committedDurableState != null) {
                MatchStatsAccumulator(puuid).also {
                    it.restoreFromAdditiveSnapshots(
                        committedDurableState.overallCounters,
                        committedDurableState.championCounters
                    )
                }
            } else {
                accumulator
            }

            // Assemble recentMatches (up to 20 newest valid seasonal matches) from newly resolved matches + cachedProfile.recentMatches
            // without decoding already-folded historical matches from Redis.
            val priorRecentById = cachedProfile?.recentMatches.orEmpty()
                .mapNotNull { m -> m.metadata?.matchId?.trim()?.takeIf { it.isNotBlank() }?.let { it to m } }
                .toMap()
            val top20ValidIds = finalValidMatchIds.take(RECENT_MATCHES_LIMIT)
            val missingRecentCardIds = top20ValidIds.filter { id ->
                !resolvedMatchesById.containsKey(id) && !priorRecentById.containsKey(id)
            }
            val hydratedRecentCardById = if (missingRecentCardIds.isNotEmpty()) {
                alreadyFetchedIds.addAll(missingRecentCardIds)
                getMatchesByIds(missingRecentCardIds, region)
                    .mapNotNull { m -> m.metadata?.matchId?.trim()?.takeIf { it.isNotBlank() }?.let { it to m } }
                    .toMap()
            } else {
                emptyMap()
            }
            val recentMatches = mutableListOf<MatchDto>()
            for (id in top20ValidIds) {
                val m = resolvedMatchesById[id] ?: priorRecentById[id] ?: hydratedRecentCardById[id]
                if (m != null) {
                    recentMatches.add(m)
                }
            }

            // Safety top-up: if any match in the final recent 20 still needs backfill AND was not already fetched
            // (e.g., an earlier match 404'd and shifted cached match #21 into slot #20), enrich only those entries.
            val unenrichedRecentIds = recentMatches
                .filter { needsMatchBackfill(it) }
                .mapNotNull { it.metadata?.matchId }
                .filter { it !in alreadyFetchedIds }
            if (unenrichedRecentIds.isNotEmpty()) {
                val topUpFetched = unenrichedRecentIds.map { matchId ->
                    async {
                        try {
                            riotApiService.getMatchById(matchId, region)
                        } catch (e: Exception) {
                            null
                        }
                    }
                }.awaitAll().filterNotNull()
                val topUpById = topUpFetched.associateBy { it.metadata?.matchId }
                val topUpToCache = LinkedHashMap<String, MatchDto>(topUpFetched.size)
                for (match in topUpFetched) {
                    val matchId = match.metadata?.matchId
                    if (matchId != null) {
                        topUpToCache[getMatchCacheKey(matchId, region)] = match
                    }
                }
                cacheMatchesBatch(topUpToCache, MATCH_CACHE_TTL)
                for (i in recentMatches.indices) {
                    val mid = recentMatches[i].metadata?.matchId
                    val replacement = if (mid != null) topUpById[mid] else null
                    if (replacement != null) {
                        recentMatches[i] = replacement
                        recent20BackfillCount++
                    }
                }
            }

            if (legacyRoleQuestBackfillEnabled && recentMatches.isNotEmpty()) {
                val (refreshedRecent, _) = refreshLegacyRoleQuestMatchesBounded(
                    matches = recentMatches,
                    region = normalizedRegion,
                    excludedIds = alreadyFetchedIds
                )
                recentMatches.clear()
                recentMatches.addAll(refreshedRecent)
            }

            val (championStats, overallStats) = finalAccumulator.getResult()
            val matchOnlyImprovementStats = timelineAnalysisService.computeImprovementStats(
                timelines = emptyList(),
                puuid = puuid,
                allMatches = recentMatches
            )
            
            val isProgressivePending = isProgressiveColdFastPath && finalValidMatchIds.size >= RECENT_MATCHES_LIMIT
            val updatedProfile = SummonerProfileDto(
                puuid = puuid,
                gameName = summonerName,
                tagLine = tagLine,
                summonerLevel = refreshedLevel,
                profileIconId = refreshedIconId,
                soloQueueRank = freshRank,
                recentMatches = recentMatches,
                allMatchIds = finalValidMatchIds,
                championStats = championStats,
                overallStats = overallStats,
                improvementStats = matchOnlyImprovementStats,
                totalMatches = finalValidMatchIds.size,
                lastRefreshed = Instant.ofEpochMilli(timeProvider.now()),
                seasonBackfillPending = isProgressivePending
            )
            
            redisCacheService.set(cacheKey, updatedProfile, PROFILE_CACHE_TTL)
            if (playerSeasonStatsRepository == null) {
                val canRecordVerifiedRedisMarker = !isProgressivePending &&
                    orderedPendingIds.isEmpty() &&
                    !stoppedForMemoryHeadroom &&
                    finalValidMatchIds.isNotEmpty() &&
                    excludedSet.size <= MAX_REDIS_ONLY_EXCLUDED_IDS &&
                    (isHistoryComplete ||
                        (isHistoryCapped &&
                            finalValidMatchIds.size >= DurablePlayerSeasonStatsDto.MAX_TRACKED_SEASON_MATCH_IDS &&
                            !paginationStoppedOnFailure))
                synchronized(verifiedRedisOnlyLock) {
                    if (canRecordVerifiedRedisMarker) {
                        verifiedCompleteRedisOnlySeasons.remove(redisSeasonKey)
                        while (verifiedCompleteRedisOnlySeasons.size >= MAX_REDIS_ONLY_VERIFIED_SEASONS) {
                            val eldestKey = verifiedCompleteRedisOnlySeasons.entries.firstOrNull()?.key ?: break
                            verifiedCompleteRedisOnlySeasons.remove(eldestKey)
                        }
                        verifiedCompleteRedisOnlySeasons[redisSeasonKey] = VerifiedRedisSeasonMarker(
                            seasonYear = currentYear,
                            matchCount = finalValidMatchIds.size,
                            headMatchId = finalValidMatchIds.first(),
                            tailMatchId = finalValidMatchIds.last(),
                            idsRollingHash = computeMatchIdsRollingHash(finalValidMatchIds),
                            boundedExcludedIds = excludedSet.toHashSet(),
                            historyCapped = isHistoryCapped,
                            updatedAtMs = timeProvider.now()
                        )
                    } else {
                        verifiedCompleteRedisOnlySeasons.remove(redisSeasonKey)
                    }
                }
            }
            timelineService?.invalidatePlayerPreparedCache(normalizedRegion, puuid)
            val matchProcessingMs = timeProvider.now() - matchProcessingStartMs
            val totalRefreshMs = timeProvider.now() - refreshStartMs
            logger.info(
                "Refreshed profile for {}#{} ({}): totalMs={}, metadataAndIdsMs={}, matchProcessingMs={}, validMatches={}/{}, pendingGaps={}, historyComplete={}, cacheHits={}, missingFetches={}, recent20Backfills={}, skippedOlderBackfills={}",
                summonerName, tagLine, region, totalRefreshMs, metadataAndIdsMs, matchProcessingMs,
                finalValidMatchIds.size, distinctAllMatchIds.size,
                (committedDurableState?.pendingMatchIds ?: orderedPendingIds).size,
                committedDurableState?.historyComplete ?: isHistoryComplete,
                cacheHitsCount, missingSeasonFetchCount, recent20BackfillCount, skippedOlderBackfillCount
            )
            
            return@coroutineScope updatedProfile

        } finally {
            if (ownsLock) {
                redisCacheService.delete(lockKey)
            }
        }
    }

    /**
     * Retrieves a cached profile directly. Used for pagination.
     */
    fun getCachedProfile(puuid: String, region: String): SummonerProfileDto? {
        val cacheKey = getProfileCacheKey(puuid, region)
        return redisCacheService.get(cacheKey, SummonerProfileDto::class.java)
    }

    @JvmOverloads
    suspend fun getMatchesByIds(
        matchIds: List<String>,
        region: String,
        ownerPuuid: String? = null
    ): List<com.pride.summoner_searcher_api.dto.MatchDto> = kotlinx.coroutines.coroutineScope {
        if (matchIds.isEmpty()) return@coroutineScope emptyList()
        
        val redisKeys = matchIds.map { getMatchCacheKey(it, region) }
        val cachedMatchesMap = redisCacheService.multiGet(redisKeys, com.pride.summoner_searcher_api.dto.MatchDto::class.java)
        
        val missingIds = matchIds.filter { id ->
            val cached = cachedMatchesMap[getMatchCacheKey(id, region)]
            needsMatchBackfill(cached)
        }
        val fetchSemaphore = kotlinx.coroutines.sync.Semaphore(matchFetchConcurrencyPerRefresh)
        val fetchedMatches = missingIds.map { matchId ->
            async {
                fetchSemaphore.acquire()
                try {
                    riotApiService.getMatchById(matchId, region)
                } catch (e: kotlinx.coroutines.CancellationException) {
                    throw e
                } catch (e: Exception) {
                    null
                } finally {
                    fetchSemaphore.release()
                }
            }
        }.awaitAll().filterNotNull()
        
        val fetchedById = fetchedMatches.associateBy { it.metadata?.matchId }
        val fetchedToCache = LinkedHashMap<String, MatchDto>(fetchedMatches.size)
        for (match in fetchedMatches) {
            val mid = match.metadata?.matchId
            if (mid != null) {
                fetchedToCache[getMatchCacheKey(mid, region)] = match
            }
        }
        cacheMatchesBatch(fetchedToCache, MATCH_CACHE_TTL)
        
        // Index players found in these new matches for autocomplete search
        if (fetchedMatches.isNotEmpty()) {
            indexPlayersFromMatches(fetchedMatches, region)
        }
        
        val assembled = matchIds.mapNotNull { id ->
            fetchedById[id] ?: cachedMatchesMap[getMatchCacheKey(id, region)]
        }

        if (!legacyRoleQuestBackfillEnabled || assembled.isEmpty()) {
            return@coroutineScope assembled
        }

        val (refreshedList, updatedCount) = refreshLegacyRoleQuestMatchesBounded(
            matches = assembled,
            region = region,
            excludedIds = fetchedById.keys.filterNotNull().toSet()
        )
        if (updatedCount > 0 && !ownerPuuid.isNullOrBlank()) {
            val refreshedById = refreshedList
                .filter { (it.dtoSchemaVersion ?: 0) >= MatchDto.CURRENT_DTO_SCHEMA_VERSION }
                .mapNotNull { m -> m.metadata?.matchId?.trim()?.takeIf { it.isNotEmpty() }?.let { it to m } }
                .toMap()
            syncEmbeddedProfileRecentMatchesIfSafe(ownerPuuid, region, refreshedById)
        }
        refreshedList
    }

    /**
     * Upserts searchable participant identities from already-fetched matches while strictly preserving
     * each player's newest observed Riot ID (`gameName#tagLine`), `profileIconId`, `summonerLevel`, and `lastSeenAt`.
     *
     * - Uses each match's `info.gameCreation` timestamp as `lastSeenAt` (falling back to `timeProvider.now()` only if `<= 0`).
     * - Deduplicates within the batch by keeping the participant entry from the newest match (`max(lastSeenAt)`).
     * - Executes conditional SQL upsert (`INSERT ... ON CONFLICT (puuid) DO UPDATE ... WHERE indexed_players.last_seen_at <= EXCLUDED.last_seen_at`)
     *   inside [transactionTemplate] with zero `findAllById` read-before-write races and zero `emptyMap()` fallback overwrites.
     */
    internal fun indexPlayersFromMatches(matches: List<com.pride.summoner_searcher_api.dto.MatchDto>, region: String) {
        if (matches.isEmpty()) return
        val outcome = indexedPlayerRepository.indexParticipantsFromMatchesBounded(
            matches = matches,
            region = region,
            fallbackNowEpochMilli = timeProvider.now(),
            transactionTemplate = transactionTemplate,
            maxMatches = MAX_MATCHES_FOR_PARTICIPANT_INDEXING,
            maxPlayersPerBatch = MAX_INDEXED_PLAYERS_PER_BATCH
        )
        if (outcome.upsertedCount > 0L) {
            indexedPlayersUpsertedCounter.addAndGet(outcome.upsertedCount)
        }
        if (outcome.staleSkippedCount > 0L) {
            indexedPlayersStaleSkippedCounter.addAndGet(outcome.staleSkippedCount)
        }
    }
}

