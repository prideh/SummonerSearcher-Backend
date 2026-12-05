package com.pride.summoner_searcher_api.service

import com.pride.summoner_searcher_api.dto.LiveStatusBatchResponse
import com.pride.summoner_searcher_api.dto.LiveStatusEntryDto
import com.pride.summoner_searcher_api.dto.LiveStatusPlayerQuery
import com.pride.summoner_searcher_api.repository.IndexedPlayerRepository
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.sync.Semaphore
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import java.util.concurrent.ConcurrentHashMap

@Service
class LiveStatusService(
    private val riotApiService: RiotApiService,
    @Autowired(required = false)
    private val playerCacheService: PlayerCacheService? = null,
    @Autowired(required = false)
    private val indexedPlayerRepository: IndexedPlayerRepository? = null,
    private val timeProvider: TimeProvider = SystemTimeProvider(),
    private val memoryStatsProvider: MemoryStatsProvider = SystemMemoryStatsProvider(),
    @Value("\${cohort.collector.container-memory-limit-bytes:536870912}")
    private val configuredContainerLimitBytes: Long = 536_870_912L,
    @Value("\${cohort.collector.max-memory-utilization-ratio:0.78}")
    private val maxMemoryUtilizationRatio: Double = 0.78,
    @Value("\${cohort.collector.min-free-memory-bytes:67108864}")
    private val minFreeMemoryBytes: Long = 67_108_864L
) {

    private val logger = LoggerFactory.getLogger(javaClass)

    private data class CachedLiveEntry(
        val entry: LiveStatusEntryDto,
        val expiresAtMs: Long
    )

    private data class CachedRiotIdEntry(
        val puuid: String,
        val expiresAtMs: Long
    )

    private val statusCacheLock = Any()
    private val statusCache = object : LinkedHashMap<String, CachedLiveEntry>(64, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, CachedLiveEntry>?): Boolean {
            return size > MAX_STATUS_CACHE_ENTRIES
        }
    }

    private val riotIdCacheLock = Any()
    private val riotIdCache = object : LinkedHashMap<String, CachedRiotIdEntry>(64, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, CachedRiotIdEntry>?): Boolean {
            return size > MAX_RIOT_ID_CACHE_ENTRIES
        }
    }

    private val inFlightLookups = ConcurrentHashMap<String, CompletableDeferred<LiveStatusEntryDto>>()
    private val regionBackoffUntilMs = ConcurrentHashMap<String, Long>()
    private val lookupSemaphore = Semaphore(MAX_CONCURRENT_LOOKUPS)

    companion object {
        const val MAX_BATCH_SIZE = 50
        const val MAX_STATUS_CACHE_ENTRIES = 2_000
        const val MAX_RIOT_ID_CACHE_ENTRIES = 2_000
        const val LIVE_STATUS_TTL_MS = 90_000L
        const val RIOT_ID_TTL_MS = 3_600_000L
        const val MAX_CONCURRENT_LOOKUPS = 6
        const val DEFAULT_429_BACKOFF_MS = 30_000L

        fun normalizeRegion(region: String): String = region.trim().lowercase()

        fun buildQueryKey(query: LiveStatusPlayerQuery): String? {
            val regionUpper = query.region.trim().uppercase()
            if (regionUpper.isEmpty()) return null
            val puuid = query.puuid?.trim().orEmpty()
            if (puuid.isNotEmpty()) {
                return "$regionUpper:$puuid"
            }
            val gameName = query.gameName?.trim().orEmpty()
            val tagLine = query.tagLine?.trim().orEmpty()
            if (gameName.isNotEmpty() && tagLine.isNotEmpty()) {
                return "$regionUpper:${gameName.lowercase()}#${tagLine.lowercase()}"
            }
            return null
        }
    }

    internal fun hasMemoryHeadroom(): Boolean {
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
            if (effectiveLimit <= 0L) return false
            val freeBytes = (effectiveLimit - effectiveUsed).coerceAtLeast(0L)
            val ratio = effectiveUsed.toDouble() / effectiveLimit.toDouble()
            ratio.isFinite() && ratio < maxMemoryUtilizationRatio && freeBytes >= minFreeMemoryBytes
        } catch (e: Exception) {
            logger.warn("LiveStatusService memory headroom check failed; failing safe (false): {}", e.message)
            false
        }
    }

    suspend fun getBatchLiveStatuses(players: List<LiveStatusPlayerQuery>): LiveStatusBatchResponse = coroutineScope {
        if (players.isEmpty()) {
            return@coroutineScope LiveStatusBatchResponse(emptyMap())
        }

        val capped = LinkedHashMap<String, LiveStatusPlayerQuery>(minOf(players.size, MAX_BATCH_SIZE))
        for (query in players) {
            val key = buildQueryKey(query) ?: continue
            if (!capped.containsKey(key)) {
                capped[key] = query
                if (capped.size >= MAX_BATCH_SIZE) break
            }
        }

        val results = capped.entries.map { (key, query) ->
            async {
                key to resolveSinglePlayer(query)
            }
        }.awaitAll().toMap()

        LiveStatusBatchResponse(statuses = results)
    }

    private suspend fun resolveSinglePlayer(query: LiveStatusPlayerQuery): LiveStatusEntryDto {
        val region = normalizeRegion(query.region)
        val nowMs = timeProvider.now()
        val directPuuid = query.puuid?.trim()?.takeIf { it.isNotEmpty() }
        val puuid = directPuuid ?: resolvePuuidForRiotId(region, query.gameName.orEmpty(), query.tagLine.orEmpty())
            ?: return LiveStatusEntryDto(status = "unknown", checkedAtMs = nowMs)

        val cacheKey = "$region:$puuid"
        getCachedStatus(cacheKey, nowMs)?.let { return it }

        if (!hasMemoryHeadroom()) {
            return LiveStatusEntryDto(status = "unknown", checkedAtMs = nowMs)
        }

        val backoffUntil = regionBackoffUntilMs[region] ?: 0L
        if (nowMs < backoffUntil) {
            return LiveStatusEntryDto(status = "unknown", checkedAtMs = nowMs)
        }

        val existingFlight = inFlightLookups[cacheKey]
        if (existingFlight != null) {
            return existingFlight.await()
        }

        val newFlight = CompletableDeferred<LiveStatusEntryDto>()
        val raceWinner = inFlightLookups.putIfAbsent(cacheKey, newFlight)
        if (raceWinner != null) {
            return raceWinner.await()
        }

        try {
            // Re-check cache after winning single-flight slot
            getCachedStatus(cacheKey, timeProvider.now())?.let { cached ->
                newFlight.complete(cached)
                return cached
            }

            lookupSemaphore.acquire()
            val entry = try {
                val checkedAt = timeProvider.now()
                if (!hasMemoryHeadroom() || checkedAt < (regionBackoffUntilMs[region] ?: 0L)) {
                    LiveStatusEntryDto(status = "unknown", checkedAtMs = checkedAt)
                } else {
                    when (val probe = riotApiService.probeActiveGameStatus(puuid, region)) {
                        is RiotApiService.ActiveGameProbeResult.Live -> {
                            val liveEntry = LiveStatusEntryDto(
                                status = "live",
                                gameMode = probe.gameMode,
                                queueId = probe.queueId,
                                gameStartTime = probe.gameStartTime,
                                checkedAtMs = checkedAt
                            )
                            putCachedStatus(cacheKey, liveEntry, checkedAt + LIVE_STATUS_TTL_MS)
                            liveEntry
                        }
                        is RiotApiService.ActiveGameProbeResult.Offline -> {
                            val offlineEntry = LiveStatusEntryDto(
                                status = "offline",
                                checkedAtMs = checkedAt
                            )
                            putCachedStatus(cacheKey, offlineEntry, checkedAt + LIVE_STATUS_TTL_MS)
                            offlineEntry
                        }
                        is RiotApiService.ActiveGameProbeResult.RateLimited -> {
                            val backoffMs = probe.retryAfterMs.coerceAtLeast(DEFAULT_429_BACKOFF_MS)
                            regionBackoffUntilMs[region] = checkedAt + backoffMs
                            logger.warn("LiveStatusService hit 429 on region={}; backing off for {}ms", region, backoffMs)
                            LiveStatusEntryDto(status = "unknown", checkedAtMs = checkedAt)
                        }
                        is RiotApiService.ActiveGameProbeResult.Unknown -> {
                            LiveStatusEntryDto(status = "unknown", checkedAtMs = checkedAt)
                        }
                    }
                }
            } finally {
                lookupSemaphore.release()
            }

            newFlight.complete(entry)
            return entry
        } catch (e: Exception) {
            val fallback = LiveStatusEntryDto(status = "unknown", checkedAtMs = timeProvider.now())
            newFlight.complete(fallback)
            return fallback
        } finally {
            inFlightLookups.remove(cacheKey, newFlight)
        }
    }

    private suspend fun resolvePuuidForRiotId(region: String, gameName: String, tagLine: String): String? {
        val trimmedName = gameName.trim()
        val trimmedTag = tagLine.trim()
        if (region.isEmpty() || trimmedName.isEmpty() || trimmedTag.isEmpty()) return null

        val riotIdKey = "$region:${trimmedName.lowercase()}#${trimmedTag.lowercase()}"
        val nowMs = timeProvider.now()

        synchronized(riotIdCacheLock) {
            val cached = riotIdCache[riotIdKey]
            if (cached != null && nowMs < cached.expiresAtMs) {
                return cached.puuid
            }
        }

        playerCacheService?.findCachedPuuidByRiotId(region, trimmedName, trimmedTag)?.let { cachedPuuid ->
            putCachedRiotId(riotIdKey, cachedPuuid, nowMs + RIOT_ID_TTL_MS)
            return cachedPuuid
        }

        runCatching {
            indexedPlayerRepository
                ?.findTop8ByGameNameStartingWithIgnoreCaseOrderByLastSeenAtDesc(trimmedName)
                ?.firstOrNull {
                    it.gameName.equals(trimmedName, ignoreCase = true) &&
                        it.tagLine.equals(trimmedTag, ignoreCase = true) &&
                        it.region.equals(region, ignoreCase = true)
                }?.puuid
        }.getOrNull()?.let { dbPuuid ->
            putCachedRiotId(riotIdKey, dbPuuid, nowMs + RIOT_ID_TTL_MS)
            return dbPuuid
        }

        if (!hasMemoryHeadroom() || nowMs < (regionBackoffUntilMs[region] ?: 0L)) {
            return null
        }

        return try {
            lookupSemaphore.acquire()
            try {
                val account = riotApiService.getAccountByRiotId(trimmedName, trimmedTag, region)
                val resolvedPuuid = account?.puuid?.trim()?.takeIf { it.isNotEmpty() }
                if (resolvedPuuid != null) {
                    putCachedRiotId(riotIdKey, resolvedPuuid, timeProvider.now() + RIOT_ID_TTL_MS)
                    playerCacheService?.recordVerifiedRiotIdOwner(
                        region = region,
                        queriedName = trimmedName,
                        queriedTag = trimmedTag,
                        canonicalName = account.gameName,
                        canonicalTag = account.tagLine,
                        verifiedPuuid = resolvedPuuid
                    )
                }
                resolvedPuuid
            } finally {
                lookupSemaphore.release()
            }
        } catch (e: Exception) {
            logger.debug("Failed to resolve Riot ID {}#{} ({}) for live status: {}", trimmedName, trimmedTag, region, e.message)
            null
        }
    }

    private fun getCachedStatus(cacheKey: String, nowMs: Long): LiveStatusEntryDto? {
        synchronized(statusCacheLock) {
            val cached = statusCache[cacheKey] ?: return null
            if (nowMs >= cached.expiresAtMs) {
                statusCache.remove(cacheKey)
                return null
            }
            return cached.entry
        }
    }

    private fun putCachedStatus(cacheKey: String, entry: LiveStatusEntryDto, expiresAtMs: Long) {
        synchronized(statusCacheLock) {
            statusCache[cacheKey] = CachedLiveEntry(entry, expiresAtMs)
        }
    }

    private fun putCachedRiotId(riotIdKey: String, puuid: String, expiresAtMs: Long) {
        synchronized(riotIdCacheLock) {
            riotIdCache[riotIdKey] = CachedRiotIdEntry(puuid, expiresAtMs)
        }
    }

    internal fun statusCacheSizeForTest(): Int = synchronized(statusCacheLock) { statusCache.size }
}
