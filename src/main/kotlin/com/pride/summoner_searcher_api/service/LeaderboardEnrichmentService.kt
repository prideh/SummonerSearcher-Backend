package com.pride.summoner_searcher_api.service

import com.fasterxml.jackson.databind.ObjectMapper
import com.pride.summoner_searcher_api.dto.LeaderboardEnrichmentBatchResponse
import com.pride.summoner_searcher_api.dto.LeaderboardEnrichmentEntryDto
import com.pride.summoner_searcher_api.dto.LeaderboardEnrichmentPlayerQuery
import com.pride.summoner_searcher_api.dto.MatchDto
import com.pride.summoner_searcher_api.dto.SummonerProfileDto
import com.pride.summoner_searcher_api.repository.IndexedPlayerRepository
import com.pride.summoner_searcher_api.repository.PlayerSeasonStatsRepository
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import java.time.Instant
import java.time.ZoneOffset

@Service
class LeaderboardEnrichmentService(
    private val redisCacheService: RedisCacheService,
    private val challengerLeagueService: ChallengerLeagueService,
    @Autowired(required = false)
    private val playerCacheService: PlayerCacheService? = null,
    @Autowired(required = false)
    private val indexedPlayerRepository: IndexedPlayerRepository? = null,
    @Autowired(required = false)
    private val playerSeasonStatsRepository: PlayerSeasonStatsRepository? = null,
    private val objectMapper: ObjectMapper = ObjectMapper().findAndRegisterModules(),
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

    private data class CachedEnrichment(
        val entry: LeaderboardEnrichmentEntryDto,
        val expiresAtMs: Long
    )

    private val cacheLock = Any()
    private val cache = object : LinkedHashMap<String, CachedEnrichment>(64, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, CachedEnrichment>?): Boolean {
            return size > MAX_CACHE_ENTRIES
        }
    }

    companion object {
        const val MAX_BATCH_SIZE = 20
        const val MAX_CACHE_ENTRIES = 1_000
        const val ENRICHMENT_TTL_MS = 300_000L // 5 minutes

        fun buildPlayerKey(region: String, query: LeaderboardEnrichmentPlayerQuery): String? {
            val regionUpper = region.trim().uppercase()
            if (regionUpper.isEmpty()) return null
            val puuid = query.puuid?.trim().orEmpty()
            if (puuid.isNotEmpty()) return "$regionUpper:$puuid"
            val gName = query.gameName?.trim()?.lowercase().orEmpty()
            val tLine = query.tagLine?.trim()?.lowercase().orEmpty()
            if (gName.isNotEmpty() && tLine.isNotEmpty()) return "$regionUpper:$gName#$tLine"
            return null
        }

        internal fun mapPositionToShortRole(rawPosition: String?): String? {
            return when (rawPosition?.trim()?.uppercase()) {
                "TOP" -> "TOP"
                "JUNGLE" -> "JGL"
                "MIDDLE", "MID" -> "MID"
                "BOTTOM", "BOT" -> "ADC"
                "UTILITY", "SUPPORT" -> "SUP"
                else -> null
            }
        }
    }

    internal fun hasMemoryHeadroom(): Boolean {
        return try {
            val raw = memoryStatsProvider.sample()
            if (raw.jvmHeapMaxBytes <= 0L || raw.jvmHeapUsedBytes < 0L) return false
            val safeContainerCap = configuredContainerLimitBytes.coerceAtLeast(1L)
            val hasBoundedCgroup = raw.cgroupMemoryMaxBytes != null && raw.cgroupMemoryMaxBytes in 1L..2_147_483_648L
            if (hasBoundedCgroup && (raw.cgroupMemoryCurrentBytes == null || raw.cgroupMemoryCurrentBytes <= 0L)) {
                return false
            }
            val effectiveLimit = if (hasBoundedCgroup) minOf(safeContainerCap, raw.cgroupMemoryMaxBytes!!) else raw.jvmHeapMaxBytes
            val effectiveUsed = if (hasBoundedCgroup) maxOf(raw.cgroupMemoryCurrentBytes!!, raw.jvmHeapUsedBytes) else raw.jvmHeapUsedBytes
            if (effectiveLimit <= 0L) return false
            val freeBytes = (effectiveLimit - effectiveUsed).coerceAtLeast(0L)
            val ratio = effectiveUsed.toDouble() / effectiveLimit.toDouble()
            ratio.isFinite() && ratio < maxMemoryUtilizationRatio && freeBytes >= minFreeMemoryBytes
        } catch (_: Exception) {
            false
        }
    }

    /**
     * Cache-only batched enrichment for visible leaderboard rows (0 Riot API calls):
     * - Top-3 champions from Redis cached profile OR Postgres `player_season_stats`.
     * - Primary role from Redis cached profile `recentMatches` (`null` when uncached).
     * - 24h LP trend from `ChallengerLeagueService` bounded snapshot history (`null` until >= 2 snapshots).
     */
    fun getBatchEnrichment(region: String, players: List<LeaderboardEnrichmentPlayerQuery>): LeaderboardEnrichmentBatchResponse {
        if (players.isEmpty() || !hasMemoryHeadroom()) {
            return LeaderboardEnrichmentBatchResponse(emptyMap())
        }
        val normalizedRegion = region.trim().lowercase()
        val nowMs = timeProvider.now()
        val currentYear = Instant.ofEpochMilli(nowMs).atZone(ZoneOffset.UTC).year
        val result = LinkedHashMap<String, LeaderboardEnrichmentEntryDto>(minOf(players.size, MAX_BATCH_SIZE))

        for (query in players) {
            val key = buildPlayerKey(region, query) ?: continue
            if (result.containsKey(key)) continue

            val cached = synchronized(cacheLock) {
                val entry = cache[key]
                if (entry != null && nowMs < entry.expiresAtMs) entry.entry else {
                    cache.remove(key)
                    null
                }
            }
            if (cached != null) {
                result[key] = cached
            } else {
                val computed = computeCacheOnlyEntry(normalizedRegion, currentYear, query)
                synchronized(cacheLock) {
                    cache[key] = CachedEnrichment(computed, nowMs + ENRICHMENT_TTL_MS)
                }
                result[key] = computed
            }
            if (result.size >= MAX_BATCH_SIZE) break
        }

        return LeaderboardEnrichmentBatchResponse(enrichments = result)
    }

    private fun computeCacheOnlyEntry(
        normalizedRegion: String,
        currentYear: Int,
        query: LeaderboardEnrichmentPlayerQuery
    ): LeaderboardEnrichmentEntryDto {
        val puuid = query.puuid?.trim()?.takeIf { it.isNotEmpty() }
            ?: resolveCachedPuuid(normalizedRegion, query.gameName.orEmpty(), query.tagLine.orEmpty())

        var role: String? = null
        var champions: List<String> = emptyList()

        if (puuid != null) {
            val cachedProfile = runCatching {
                redisCacheService.get("player:profile:$puuid:$normalizedRegion", SummonerProfileDto::class.java)
            }.getOrNull()

            if (cachedProfile != null) {
                champions = cachedProfile.championStats
                    .sortedByDescending { it.games }
                    .take(3)
                    .map { it.championName }
                    .filter { it.isNotBlank() }
                role = derivePrimaryRoleFromMatches(cachedProfile.recentMatches.orEmpty(), puuid)
            }

            val seasonRepo = playerSeasonStatsRepository
            if (champions.isEmpty() && seasonRepo != null) {
                champions = runCatching {
                    val entity = seasonRepo.findByRegionAndPuuidAndSeasonYearAndQueueId(
                        region = normalizedRegion,
                        puuid = puuid,
                        seasonYear = currentYear,
                        queueId = 420
                    ) ?: return@runCatching emptyList()
                    val dto = objectMapper.readValue(entity.stateJson, DurablePlayerSeasonStatsDto::class.java)
                    dto.championCounters
                        .sortedByDescending { it.games }
                        .take(3)
                        .map { it.championName }
                        .filter { it.isNotBlank() }
                }.getOrDefault(emptyList())
            }
        }

        val (lpDelta24h, lpHistory) = challengerLeagueService.getLpTrend(
            region = normalizedRegion,
            puuid = puuid,
            gameName = query.gameName,
            tagLine = query.tagLine,
            currentLp = query.leaguePoints
        )

        return LeaderboardEnrichmentEntryDto(
            role = role,
            champions = champions,
            lpDelta24h = lpDelta24h,
            lpHistory = lpHistory
        )
    }

    private fun resolveCachedPuuid(normalizedRegion: String, gameName: String, tagLine: String): String? {
        val trimmedName = gameName.trim()
        val trimmedTag = tagLine.trim()
        if (trimmedName.isEmpty() || trimmedTag.isEmpty()) return null

        playerCacheService?.findCachedPuuidByRiotId(normalizedRegion, trimmedName, trimmedTag)?.let { return it }

        return runCatching {
            indexedPlayerRepository
                ?.findTop8ByGameNameStartingWithIgnoreCaseOrderByLastSeenAtDesc(trimmedName)
                ?.firstOrNull {
                    it.gameName.equals(trimmedName, ignoreCase = true) &&
                        it.tagLine.equals(trimmedTag, ignoreCase = true) &&
                        it.region.equals(normalizedRegion, ignoreCase = true)
                }?.puuid
        }.getOrNull()
    }

    private fun derivePrimaryRoleFromMatches(matches: List<MatchDto>, puuid: String): String? {
        if (matches.isEmpty()) return null
        val counts = HashMap<String, Int>(5)
        for (match in matches) {
            val participant = match.info?.participants?.firstOrNull { it.puuid == puuid } ?: continue
            val role = mapPositionToShortRole(participant.teamPosition ?: participant.individualPosition) ?: continue
            counts[role] = (counts[role] ?: 0) + 1
        }
        return counts.maxByOrNull { it.value }?.key
    }
}
