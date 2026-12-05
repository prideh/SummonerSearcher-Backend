package com.pride.summoner_searcher_api.service

import com.fasterxml.jackson.databind.ObjectMapper
import com.pride.summoner_searcher_api.dto.ChampionStatsDto
import com.pride.summoner_searcher_api.dto.LeaderboardEnrichmentPlayerQuery
import com.pride.summoner_searcher_api.dto.LeagueEntryDto
import com.pride.summoner_searcher_api.dto.LeagueListDTO
import com.pride.summoner_searcher_api.dto.MatchDto
import com.pride.summoner_searcher_api.dto.SummonerProfileDto
import com.pride.summoner_searcher_api.model.PlayerSeasonStatsEntity
import com.pride.summoner_searcher_api.repository.PlayerSeasonStatsRepository
import io.mockk.every
import io.mockk.mockk
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

class LeaderboardEnrichmentServiceTest {

    private val objectMapper = ObjectMapper().findAndRegisterModules()

    private fun healthyMem(): MemoryStatsProvider = object : MemoryStatsProvider {
        override fun sample() = RawMemorySample(
            jvmHeapUsedBytes = 50L * 1024 * 1024,
            jvmHeapCommittedBytes = 100L * 1024 * 1024,
            jvmHeapMaxBytes = 200L * 1024 * 1024,
            cgroupMemoryCurrentBytes = 200L * 1024 * 1024,
            cgroupMemoryMaxBytes = 512L * 1024 * 1024
        )
    }

    private fun tightMem(): MemoryStatsProvider = object : MemoryStatsProvider {
        override fun sample() = RawMemorySample(
            jvmHeapUsedBytes = 100L * 1024 * 1024,
            jvmHeapCommittedBytes = 150L * 1024 * 1024,
            jvmHeapMaxBytes = 200L * 1024 * 1024,
            cgroupMemoryCurrentBytes = 403L * 1024 * 1024,
            cgroupMemoryMaxBytes = 512L * 1024 * 1024
        )
    }

    @Test
    fun `enriches cached profile role, season champions, and 24h LP snapshots with zero Riot calls`() {
        val redisCache = mockk<RedisCacheService>()
        val riotApiService = mockk<RiotApiService>()
        val playerCache = mockk<PlayerCacheService>()
        val seasonRepo = mockk<PlayerSeasonStatsRepository>()

        val challengerService = ChallengerLeagueService(
            redisCacheService = redisCache,
            riotApiService = riotApiService
        )

        val nowMs = System.currentTimeMillis()
        // Record 2 LP snapshots for Agurin#EUW (+42 LP)
        val snap1 = LeagueListDTO(
            tier = "CHALLENGER", leagueId = "l1", queue = "RANKED_SOLO_5x5", name = "C",
            entries = listOf(objectMapper.readValue("""{"puuid":"p-agurin","gameName":"Agurin","tagLine":"EUW","leaguePoints":1600,"wins":10,"losses":5}""", LeagueEntryDto::class.java))
        )
        val snap2 = LeagueListDTO(
            tier = "CHALLENGER", leagueId = "l1", queue = "RANKED_SOLO_5x5", name = "C",
            entries = listOf(objectMapper.readValue("""{"puuid":"p-agurin","gameName":"Agurin","tagLine":"EUW","leaguePoints":1642,"wins":12,"losses":5}""", LeagueEntryDto::class.java))
        )
        challengerService.recordLpSnapshot("euw1", snap1, nowMs - 3_600_000L)
        challengerService.recordLpSnapshot("euw1", snap2, nowMs)

        every { playerCache.findCachedPuuidByRiotId("euw1", "Agurin", "EUW") } returns "p-agurin"
        every { playerCache.findCachedPuuidByRiotId("euw1", "SeasonOnly", "EUW") } returns "p-season"
        every { playerCache.findCachedPuuidByRiotId("euw1", "Uncached", "EUW") } returns null

        val matchJson = """
            {
              "metadata": {"dataVersion":"2","matchId":"EUW1_1","participants":["p-agurin"]},
              "info": {
                "gameCreation": $nowMs, "gameDuration": 1800, "gameMode": "CLASSIC", "gameType": "MATCHED_GAME",
                "gameVersion": "16.5.1", "queueId": 420,
                "participants": [{"puuid":"p-agurin","championName":"Elise","teamPosition":"JUNGLE","individualPosition":"JUNGLE","teamId":100,"win":true,"kills":5,"deaths":1,"assists":8,"totalMinionsKilled":150,"neutralMinionsKilled":50,"champLevel":15,"summoner1Id":4,"summoner2Id":11,"item0":0,"item1":0,"item2":0,"item3":0,"item4":0,"item5":0,"item6":0}],
                "teams": []
              }
            }
        """.trimIndent()
        val matchDto = objectMapper.readValue(matchJson, MatchDto::class.java)
        val cachedAgurin = SummonerProfileDto(
            puuid = "p-agurin", gameName = "Agurin", tagLine = "EUW", summonerLevel = 500, profileIconId = 1,
            soloQueueRank = null, recentMatches = listOf(matchDto),
            championStats = listOf(
                objectMapper.readValue("""{"championName":"Elise","games":50,"wins":35,"losses":15,"kills":200,"deaths":50,"assists":300,"soloKills":20,"winRate":70.0,"kda":10.0,"averageKills":4.0,"averageDeaths":1.0,"averageAssists":6.0,"averageCsPerMinute":6.5,"averageSoloKills":0.4,"averageTurretPlates":0.5}""", ChampionStatsDto::class.java),
                objectMapper.readValue("""{"championName":"KhaZix","games":30,"wins":18,"losses":12,"kills":150,"deaths":60,"assists":120,"soloKills":15,"winRate":60.0,"kda":4.5,"averageKills":5.0,"averageDeaths":2.0,"averageAssists":4.0,"averageCsPerMinute":6.8,"averageSoloKills":0.5,"averageTurretPlates":0.3}""", ChampionStatsDto::class.java)
            )
        )
        every { redisCache.get("player:profile:p-agurin:euw1", SummonerProfileDto::class.java) } returns cachedAgurin
        every { redisCache.get("player:profile:p-season:euw1", SummonerProfileDto::class.java) } returns null

        val seasonDto = DurablePlayerSeasonStatsDto(
            schemaVersion = 1, region = "euw1", puuid = "p-season", seasonYear = 2026, queueId = 420,
            processedMatchIds = listOf("EUW1_2"), pendingMatchIds = emptyList(), excludedMatchIds = emptyList(),
            hitPreSeasonBoundary = false, firstPreSeasonMatchId = null, historyCapped = false, historyComplete = true,
            overallCounters = OverallAdditiveCountersSnapshot(),
            championCounters = listOf(ChampionAdditiveCountersSnapshot(championName = "Ahri", games = 40)),
            updatedAtEpochMilli = nowMs
        )
        every { seasonRepo.findByRegionAndPuuidAndSeasonYearAndQueueId("euw1", "p-season", any(), 420) } returns
            PlayerSeasonStatsEntity(
                id = UUID.randomUUID(), region = "euw1", puuid = "p-season", seasonYear = 2026, queueId = 420,
                schemaVersion = 1, historyComplete = true, historyCapped = false, foldedGamesCount = 40, pendingGamesCount = 0,
                stateJson = objectMapper.writeValueAsString(seasonDto), updatedAt = Instant.now()
            )

        val service = LeaderboardEnrichmentService(
            redisCacheService = redisCache,
            challengerLeagueService = challengerService,
            playerCacheService = playerCache,
            playerSeasonStatsRepository = seasonRepo,
            objectMapper = objectMapper,
            memoryStatsProvider = healthyMem()
        )

        val res = service.getBatchEnrichment(
            "EUW1",
            listOf(
                LeaderboardEnrichmentPlayerQuery(gameName = "Agurin", tagLine = "EUW", leaguePoints = 1642),
                LeaderboardEnrichmentPlayerQuery(gameName = "SeasonOnly", tagLine = "EUW", leaguePoints = 1500),
                LeaderboardEnrichmentPlayerQuery(gameName = "Uncached", tagLine = "EUW", leaguePoints = 1400)
            )
        )

        val agurin = res.enrichments["EUW1:agurin#euw"]!!
        assertEquals("JGL", agurin.role)
        assertEquals(listOf("Elise", "KhaZix"), agurin.champions)
        assertEquals(42, agurin.lpDelta24h)
        assertEquals(listOf(1600, 1642), agurin.lpHistory)

        val seasonOnly = res.enrichments["EUW1:seasononly#euw"]!!
        assertNull(seasonOnly.role)
        assertEquals(listOf("Ahri"), seasonOnly.champions)
        assertNull(seasonOnly.lpDelta24h)

        val uncached = res.enrichments["EUW1:uncached#euw"]!!
        assertNull(uncached.role)
        assertTrue(uncached.champions.isEmpty())
        assertNull(uncached.lpDelta24h)
    }

    @Test
    fun `returns empty map when memory headroom guard is tripped`() {
        val service = LeaderboardEnrichmentService(
            redisCacheService = mockk(relaxed = true),
            challengerLeagueService = mockk(relaxed = true),
            memoryStatsProvider = tightMem()
        )
        val res = service.getBatchEnrichment("EUW1", listOf(LeaderboardEnrichmentPlayerQuery(gameName = "Agurin", tagLine = "EUW")))
        assertTrue(res.enrichments.isEmpty())
    }
}
