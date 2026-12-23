package com.pride.summoner_searcher_api.service

import com.fasterxml.jackson.databind.ObjectMapper
import com.pride.summoner_searcher_api.dto.LeagueEntryDto
import com.pride.summoner_searcher_api.dto.MatchDto
import com.pride.summoner_searcher_api.dto.SummonerDto
import com.pride.summoner_searcher_api.dto.SummonerProfileDto
import com.pride.summoner_searcher_api.repository.IndexedPlayerRepository
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.every
import io.mockk.mockk
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.data.redis.core.ValueOperations
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap

class ProgressiveProfileTest {

    private val objectMapper = ObjectMapper().findAndRegisterModules()

    private fun buildMatch(id: String, puuid: String): MatchDto {
        val nowMs = System.currentTimeMillis()
        val json = """
            {
              "metadata": {"dataVersion":"2","matchId":"$id","participants":["$puuid"]},
              "info": {
                "gameCreation": $nowMs,
                "gameDuration": 1800,
                "gameMode": "CLASSIC",
                "gameType": "MATCHED_GAME",
                "gameVersion": "16.5.1",
                "queueId": 420,
                "participants": [{
                  "puuid": "$puuid",
                  "championName": "Ahri",
                  "kills": 8,
                  "deaths": 2,
                  "assists": 7,
                  "totalMinionsKilled": 180,
                  "neutralMinionsKilled": 10,
                  "win": true,
                  "teamId": 100,
                  "teamPosition": "MIDDLE",
                  "individualPosition": "MIDDLE",
                  "champLevel": 16,
                  "summoner1Id": 4,
                  "summoner2Id": 14,
                  "item0": 0, "item1": 0, "item2": 0, "item3": 0, "item4": 0, "item5": 0, "item6": 0
                }],
                "teams": [{"teamId": 100, "win": true}, {"teamId": 200, "win": false}]
              }
            }
        """.trimIndent()
        return objectMapper.readValue(json, MatchDto::class.java)
    }

    @Test
    fun `progressive cold load returns top 20 immediately with seasonBackfillPending true and fills full season in background`() = runBlocking {
        val redisMap = ConcurrentHashMap<String, String>()
        val valueOps = mockk<ValueOperations<String, String>>(relaxed = true)
        every { valueOps.set(any(), any(), any<Duration>()) } answers { redisMap[firstArg()] = secondArg() }
        every { valueOps.setIfAbsent(any(), any(), any<Duration>()) } answers { redisMap.putIfAbsent(firstArg(), secondArg()) == null }
        every { valueOps.get(any()) } answers { redisMap[firstArg()] }
        val stringRedisTemplate = mockk<StringRedisTemplate>(relaxed = true)
        every { stringRedisTemplate.opsForValue() } returns valueOps
        every { stringRedisTemplate.delete(any<String>()) } answers { redisMap.remove(firstArg()) != null }
        val redisCacheService = RedisCacheService(stringRedisTemplate, objectMapper)

        val riotApiService = mockk<RiotApiService>()
        val indexedPlayerRepository = mockk<IndexedPlayerRepository>(relaxed = true)
        val puuid = "test-prog-puuid"
        val top20Ids = (1..20).map { "EUW1_$it" }
        val all45Ids = (1..45).map { "EUW1_$it" }

        coEvery { riotApiService.getSummonerByPuuid(puuid, "euw1") } returns SummonerDto(
            id = "s1",
            puuid = puuid,
            summonerLevel = 300L,
            profileIconId = 1
        )
        coEvery { riotApiService.fetchLeagueRank(puuid, "euw1") } returns mockk<LeagueEntryDto>(relaxed = true)
        coEvery { riotApiService.getMatchIdsByPuuid(puuid, "euw1", 420, any(), null, 20, 0) } returns top20Ids
        coEvery { riotApiService.fetchMatchIdsWithOutcomeSince(puuid, "euw1", any()) } returns RiotApiService.MatchIdsPaginationOutcome(
            matchIds = all45Ids,
            pagesFetched = 1,
            exhaustedCleanly = true,
            stoppedOnPageFailure = false,
            hitSafetyCap = false
        )
        coEvery { riotApiService.getMatchById(any(), "euw1") } answers {
            buildMatch(firstArg(), puuid)
        }

        val healthyMemoryStats = object : MemoryStatsProvider {
            override fun sample() = RawMemorySample(
                jvmHeapUsedBytes = 64L * 1024L * 1024L,
                jvmHeapCommittedBytes = 256L * 1024L * 1024L,
                jvmHeapMaxBytes = 512L * 1024L * 1024L,
                oldGenUsedBytes = 32L * 1024L * 1024L,
                oldGenMaxBytes = 384L * 1024L * 1024L,
                oldGenUsedAfterLastGcBytes = 32L * 1024L * 1024L
            )
        }

        val service = PlayerCacheService(
            redisCacheService = redisCacheService,
            riotApiService = riotApiService,
            indexedPlayerRepository = indexedPlayerRepository,
            objectMapper = objectMapper,
            memoryStatsProvider = healthyMemoryStats
        )

        val initial = service.getPlayerProfile(
            puuid = puuid,
            region = "euw1",
            summonerName = "ProgPlayer",
            tagLine = "EUW",
            progressive = true
        )

        assertNotNull(initial)
        assertTrue(initial!!.seasonBackfillPending)
        assertEquals(20, initial.recentMatches?.size)
        assertEquals(20, initial.totalMatches)

        // Wait for background full-season backfill to complete and update Redis
        var completedProfile: SummonerProfileDto? = null
        repeat(40) {
            delay(50)
            val cached = service.getCachedProfile(puuid, "euw1")
            if (cached != null && !cached.seasonBackfillPending && cached.totalMatches == 45) {
                completedProfile = cached
                return@repeat
            }
        }

        assertNotNull(completedProfile)
        assertFalse(completedProfile!!.seasonBackfillPending)
        assertEquals(45, completedProfile!!.totalMatches)
        coVerify(atLeast = 1) { riotApiService.fetchMatchIdsWithOutcomeSince(puuid, "euw1", any()) }
    }

    @Test
    fun `progressive fast path skips measureDistinctLiveMatchDtos while background backfill records telemetry`() = runBlocking {
        val redisMap = ConcurrentHashMap<String, String>()
        val valueOps = mockk<ValueOperations<String, String>>(relaxed = true)
        every { valueOps.set(any(), any(), any<Duration>()) } answers { redisMap[firstArg()] = secondArg() }
        every { valueOps.setIfAbsent(any(), any(), any<Duration>()) } answers { redisMap.putIfAbsent(firstArg(), secondArg()) == null }
        every { valueOps.get(any()) } answers { redisMap[firstArg()] }
        val stringRedisTemplate = mockk<StringRedisTemplate>(relaxed = true)
        every { stringRedisTemplate.opsForValue() } returns valueOps
        every { stringRedisTemplate.delete(any<String>()) } answers { redisMap.remove(firstArg()) != null }
        val redisCacheService = RedisCacheService(stringRedisTemplate, objectMapper)

        val riotApiService = mockk<RiotApiService>()
        val indexedPlayerRepository = mockk<IndexedPlayerRepository>(relaxed = true)
        val puuid = "test-skip-measure-puuid"
        val top20Ids = (1..20).map { "EUW1_M_$it" }
        val all30Ids = (1..30).map { "EUW1_M_$it" }

        coEvery { riotApiService.getSummonerByPuuid(puuid, "euw1") } returns SummonerDto("s1", puuid, 300L, 1)
        coEvery { riotApiService.fetchLeagueRank(puuid, "euw1") } returns mockk<LeagueEntryDto>(relaxed = true)
        coEvery { riotApiService.getMatchIdsByPuuid(puuid, "euw1", 420, any(), null, 20, 0) } returns top20Ids
        coEvery { riotApiService.fetchMatchIdsWithOutcomeSince(puuid, "euw1", any()) } returns RiotApiService.MatchIdsPaginationOutcome(
            matchIds = all30Ids,
            pagesFetched = 1,
            exhaustedCleanly = true,
            stoppedOnPageFailure = false,
            hitSafetyCap = false
        )
        coEvery { riotApiService.getMatchById(any(), "euw1") } answers { buildMatch(firstArg(), puuid) }

        val healthyMemoryStats = object : MemoryStatsProvider {
            override fun sample() = RawMemorySample(
                jvmHeapUsedBytes = 64L * 1024L * 1024L,
                jvmHeapCommittedBytes = 256L * 1024L * 1024L,
                jvmHeapMaxBytes = 512L * 1024L * 1024L,
                oldGenUsedBytes = 32L * 1024L * 1024L,
                oldGenMaxBytes = 384L * 1024L * 1024L,
                oldGenUsedAfterLastGcBytes = 32L * 1024L * 1024L
            )
        }

        val service = PlayerCacheService(
            redisCacheService = redisCacheService,
            riotApiService = riotApiService,
            indexedPlayerRepository = indexedPlayerRepository,
            objectMapper = objectMapper,
            memoryStatsProvider = healthyMemoryStats
        )

        val initial = service.getPlayerProfile(puuid, "euw1", "SkipMeasure", "EUW", progressive = true)
        assertNotNull(initial)
        assertTrue(initial!!.seasonBackfillPending)
        assertEquals(0L, service.getDiscoveryAndSeasonWriteTelemetry()["lastRefreshPeakLiveMatchJsonBytes"])

        var completed = false
        repeat(40) {
            delay(50)
            val cached = service.getCachedProfile(puuid, "euw1")
            if (cached != null && !cached.seasonBackfillPending && cached.totalMatches == 30) {
                completed = true
                return@repeat
            }
        }
        assertTrue(completed)
        assertTrue((service.getDiscoveryAndSeasonWriteTelemetry()["lastRefreshPeakLiveMatchJsonBytes"] ?: 0L) > 0L)
    }

    @Test
    fun `preseeded Riot ID mapping skips Account-V1 on cold click and falls back cleanly if stale`() = runBlocking {
        val redisMap = ConcurrentHashMap<String, String>()
        val valueOps = mockk<ValueOperations<String, String>>(relaxed = true)
        every { valueOps.set(any(), any(), any<Duration>()) } answers { redisMap[firstArg()] = secondArg() }
        every { valueOps.setIfAbsent(any(), any(), any<Duration>()) } answers { redisMap.putIfAbsent(firstArg(), secondArg()) == null }
        every { valueOps.get(any()) } answers { redisMap[firstArg()] }
        val stringRedisTemplate = mockk<StringRedisTemplate>(relaxed = true)
        every { stringRedisTemplate.opsForValue() } returns valueOps
        every { stringRedisTemplate.delete(any<String>()) } answers { redisMap.remove(firstArg()) != null }
        val redisCacheService = RedisCacheService(stringRedisTemplate, objectMapper)

        val riotApiService = mockk<RiotApiService>()
        val indexedPlayerRepository = mockk<IndexedPlayerRepository>(relaxed = true)
        val healthyMemoryStats = object : MemoryStatsProvider {
            override fun sample() = RawMemorySample(
                jvmHeapUsedBytes = 64L * 1024L * 1024L,
                jvmHeapCommittedBytes = 256L * 1024L * 1024L,
                jvmHeapMaxBytes = 512L * 1024L * 1024L,
                oldGenUsedBytes = 32L * 1024L * 1024L,
                oldGenMaxBytes = 384L * 1024L * 1024L,
                oldGenUsedAfterLastGcBytes = 32L * 1024L * 1024L
            )
        }
        val playerCacheService = PlayerCacheService(
            redisCacheService = redisCacheService,
            riotApiService = riotApiService,
            indexedPlayerRepository = indexedPlayerRepository,
            objectMapper = objectMapper,
            memoryStatsProvider = healthyMemoryStats
        )
        val profileService = SummonerProfileService(riotApiService, playerCacheService)

        val preseededPuuid = "preseeded-puuid-1"
        playerCacheService.preseedRiotIdMappings("na1", listOf(Triple("Strompest", "TTKAE", preseededPuuid)))

        coEvery { riotApiService.getSummonerByPuuid(preseededPuuid, "na1") } returns SummonerDto("s1", preseededPuuid, 400L, 1)
        coEvery { riotApiService.fetchLeagueRank(preseededPuuid, "na1") } returns mockk<LeagueEntryDto>(relaxed = true)
        coEvery { riotApiService.getMatchIdsByPuuid(preseededPuuid, "na1", 420, any(), null, 20, 0) } returns listOf("NA1_1")
        coEvery { riotApiService.getMatchById("NA1_1", "na1") } returns buildMatch("NA1_1", preseededPuuid)

        val coldHit = profileService.getSummonerProfile("na1", "Strompest", "TTKAE", progressive = true)
        assertNotNull(coldHit)
        assertEquals(preseededPuuid, coldHit!!.puuid)
        coVerify(exactly = 0) { riotApiService.getAccountByRiotId("Strompest", "TTKAE", "na1") }

        // Stale PUUID hint 404s on shard -> evicts and falls back to Account-V1
        val stalePuuid = "stale-puuid"
        val realPuuid = "real-puuid"
        playerCacheService.preseedRiotIdMappings("na1", listOf(Triple("Renamed", "NA1", stalePuuid)))
        coEvery { riotApiService.getSummonerByPuuid(stalePuuid, "na1") } returns null
        coEvery { riotApiService.getAccountByRiotId("Renamed", "NA1", "na1") } returns com.pride.summoner_searcher_api.dto.AccountDto(realPuuid, "Renamed", "NA1")
        coEvery { riotApiService.getSummonerByPuuid(realPuuid, "na1") } returns SummonerDto("s2", realPuuid, 200L, 2)
        coEvery { riotApiService.fetchLeagueRank(realPuuid, "na1") } returns null
        coEvery { riotApiService.getMatchIdsByPuuid(realPuuid, "na1", 420, any(), null, 20, 0) } returns listOf("NA1_2")
        coEvery { riotApiService.getMatchById("NA1_2", "na1") } returns buildMatch("NA1_2", realPuuid)

        val fallbackProfile = profileService.getSummonerProfile("na1", "Renamed", "NA1", progressive = true)
        assertNotNull(fallbackProfile)
        assertEquals(realPuuid, fallbackProfile!!.puuid)
        coVerify(exactly = 1) { riotApiService.getAccountByRiotId("Renamed", "NA1", "na1") }
    }
}
