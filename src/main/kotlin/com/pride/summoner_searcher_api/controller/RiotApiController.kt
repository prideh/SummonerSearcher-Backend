package com.pride.summoner_searcher_api.controller

import com.pride.summoner_searcher_api.annotation.CurrentUser
import com.pride.summoner_searcher_api.dto.CurrentGameInfo
import com.pride.summoner_searcher_api.dto.LeagueListDTO
import com.pride.summoner_searcher_api.dto.PlatformStatusDto
import com.pride.summoner_searcher_api.dto.SummonerProfileDto
import com.pride.summoner_searcher_api.model.User
import com.pride.summoner_searcher_api.service.ChallengerLeagueService
import com.pride.summoner_searcher_api.service.RiotApiService
import com.pride.summoner_searcher_api.service.SummonerProfileService
import com.pride.summoner_searcher_api.service.UserService
import kotlinx.coroutines.runBlocking
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

/**
 * Controller for handling all public-facing requests related to the Riot Games API.
 * All endpoints in this controller require authentication.
 */
@RestController
@RequestMapping("/api/riot")
class RiotApiController(
    private val riotApiService: RiotApiService,
    private val challengerLeagueService: ChallengerLeagueService,
    private val userService: UserService,
    private val summonerProfileService: SummonerProfileService,
    private val redisCacheService: com.pride.summoner_searcher_api.service.RedisCacheService,
    private val cohortBenchmarkService: com.pride.summoner_searcher_api.service.CohortBenchmarkService? = null,
    private val liveStatusService: com.pride.summoner_searcher_api.service.LiveStatusService? = null,
    private val leaderboardEnrichmentService: com.pride.summoner_searcher_api.service.LeaderboardEnrichmentService? = null,
    private val playerCacheService: com.pride.summoner_searcher_api.service.PlayerCacheService? = null,
    private val coldProfileLoadRateLimiter: com.pride.summoner_searcher_api.service.ColdProfileLoadRateLimiter? = null
) {

    /**
     * Fetches the challenger leaderboard for a given region.
     * This data is read directly from the cache and is populated by a background job.
     * @param region The server region for the leaderboard (e.g., "euw1", "na1").
     * @return A [LeagueListDTO] containing the leaderboard, or null if not found in cache.
     */
    @GetMapping("/leaderboards/challenger/{region}")
    fun getChallengerLeague(@PathVariable region: String): ResponseEntity<LeagueListDTO?> {
        val queue = "RANKED_SOLO_5x5"
        val challengerLeague = challengerLeagueService.getChallengerLeagueFromCache(region, queue)
        if (challengerLeague == null || challengerLeague.entries.isEmpty()) {
            return ResponseEntity.status(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE).build()
        }
        val mappingsToPreseed = challengerLeague.entries.mapNotNull { entry ->
            val gn = entry.gameName?.trim()?.takeIf { it.isNotEmpty() }
            val tl = entry.tagLine?.trim()?.takeIf { it.isNotEmpty() }
            val puuid = entry.puuid?.trim()?.takeIf { it.isNotEmpty() }
            if (gn != null && tl != null && puuid != null) Triple(gn, tl, puuid) else null
        }
        playerCacheService?.preseedRiotIdMappings(region, mappingsToPreseed)
        return ResponseEntity.ok(challengerLeague)
    }

    /**
     * Cache-only batched enrichment for visible leaderboard rows (0 Riot API calls).
     */
    @org.springframework.web.bind.annotation.PostMapping("/leaderboards/challenger/{region}/enrichment/batch")
    fun getLeaderboardEnrichmentBatch(
        @PathVariable region: String,
        @org.springframework.web.bind.annotation.RequestBody request: com.pride.summoner_searcher_api.dto.LeaderboardEnrichmentBatchRequest
    ): ResponseEntity<com.pride.summoner_searcher_api.dto.LeaderboardEnrichmentBatchResponse> {
        val service = leaderboardEnrichmentService
            ?: return ResponseEntity.ok(com.pride.summoner_searcher_api.dto.LeaderboardEnrichmentBatchResponse(emptyMap()))
        return ResponseEntity.ok(service.getBatchEnrichment(region, request.players))
    }

    /**
     * Fetches the current server status for a given region from the Riot API.
     * @param region The server region for the status check (e.g., "euw1", "na1").
     * @return A [PlatformStatusDto] containing the simplified status, or null if not found.
     */
    @GetMapping("/status/{region}")
    fun getPlatformData(@PathVariable region: String): ResponseEntity<PlatformStatusDto?> = runBlocking {
        val platformData = riotApiService.getPlatformData(region)
        ResponseEntity.ok(platformData)
    }

    /**
     * The main endpoint for searching for a summoner by their Riot ID (game name + tagline).
     * It orchestrates the two-step verification and caching logic handled by the [SummonerProfileService].
     * If the search is successful, it also adds the query to the logged-in user's recent searches.
     * @param region The server region to search on.
     * @param summonerName The game name part of the Riot ID.
     * @param tagLine The tag line part of the Riot ID.
     * @param user The currently authenticated user, injected by our custom [@CurrentUser] annotation.
     * @return A [SummonerProfileDto] if the summoner is found, or null if they are not.
     */
    @GetMapping("/summoner/{region}/{summonerName}/{tagLine}")
    fun getSummonerProfileByRiotId(
        @PathVariable region: String,
        @PathVariable summonerName: String,
        @PathVariable tagLine: String,
        @org.springframework.web.bind.annotation.RequestParam(defaultValue = "false") refresh: Boolean = false,
        @org.springframework.web.bind.annotation.RequestParam(defaultValue = "false") progressive: Boolean = false,
        @org.springframework.web.bind.annotation.RequestParam(required = false) puuid: String? = null,
        @CurrentUser user: User?,
        request: jakarta.servlet.http.HttpServletRequest
    ): ResponseEntity<SummonerProfileDto?> = runBlocking {
        // remoteAddr is already the real client IP (RemoteIpValve, server.forward-headers-strategy=native).
        val coldLoadAdmission = coldProfileLoadRateLimiter?.admissionFor(request.remoteAddr)
            ?: com.pride.summoner_searcher_api.service.ColdLoadAdmission.UNLIMITED
        val summonerProfile = summonerProfileService.getSummonerProfile(
            region = region,
            summonerName = summonerName,
            tagLine = tagLine,
            explicitRefresh = refresh,
            progressive = progressive,
            puuidHint = puuid,
            coldLoadAdmission = coldLoadAdmission
        )

        // If the summoner was found and we have a logged-in user, add the search to the user's recent search history.
        if (summonerProfile != null && user != null) {
            val searchQuery = "$summonerName#$tagLine"
            userService.addRecentSearch(user, searchQuery, region)
        }

        ResponseEntity.ok(summonerProfile)
    }

    /**
     * Fetches a specific page of matches for a summoner.
     * @param region The server region.
     * @param puuid The player's PUUID.
     * @param page The page number (1-indexed).
     * @return A list of [MatchDto] for that page.
     */
    @GetMapping("/matches/{region}/{puuid}")
    fun getMatches(
        @PathVariable region: String,
        @PathVariable puuid: String,
        @org.springframework.web.bind.annotation.RequestParam(defaultValue = "1") page: Int
    ): ResponseEntity<List<com.pride.summoner_searcher_api.dto.MatchDto>> = runBlocking {
        val matches = summonerProfileService.getMatches(region, puuid, page)
        ResponseEntity.ok(matches)
    }
    /**
     * Fetches the live game for a summoner.
     * Caches the result for 5 minutes.
     */
    @GetMapping("/live-game/{region}/{puuid}")
    fun getLiveGame(
        @PathVariable region: String,
        @PathVariable puuid: String
    ): ResponseEntity<CurrentGameInfo?> = runBlocking {
        val cacheKey = "live-game:$region:$puuid"
        val cachedGame = redisCacheService.get(cacheKey, CurrentGameInfo::class.java)

        if (cachedGame != null) {
            org.slf4j.LoggerFactory.getLogger(javaClass).info("Live Game Cache HIT for $puuid in $region")
            return@runBlocking ResponseEntity.ok(cachedGame)
        }

        org.slf4j.LoggerFactory.getLogger(javaClass).info("Live Game Cache MISS for $puuid in $region. Fetching from API...")
        val liveGame = riotApiService.getActiveGameByPuuid(puuid, region)

        if (liveGame != null) {
            redisCacheService.set(cacheKey, liveGame, java.time.Duration.ofMinutes(10))
        }

        ResponseEntity.ok(liveGame)
    }

    /**
     * Batched lightweight live-game status check for player cards / leaderboard rows.
     * Uses 90s TTL in-memory cache, single-flight deduplication, concurrency cap, and memory guard.
     */
    @org.springframework.web.bind.annotation.PostMapping("/live-status/batch")
    fun getBatchLiveStatuses(
        @org.springframework.web.bind.annotation.RequestBody request: com.pride.summoner_searcher_api.dto.LiveStatusBatchRequest
    ): ResponseEntity<com.pride.summoner_searcher_api.dto.LiveStatusBatchResponse> = runBlocking {
        val service = liveStatusService
            ?: return@runBlocking ResponseEntity.ok(
                com.pride.summoner_searcher_api.dto.LiveStatusBatchResponse(emptyMap())
            )
        ResponseEntity.ok(service.getBatchLiveStatuses(request.players))
    }

    /**
     * Returns the cached or recompute-guarded cohort extraction + rate-limit verification report for [region]
     * (zero Riot API calls, bounded scans, no unguarded public recomputation).
     */
    @GetMapping("/cohorts/{region}/report")
    fun getCohortExtractionReport(
        @PathVariable region: String,
        @org.springframework.web.bind.annotation.RequestParam(required = false) patch: String? = null
    ): ResponseEntity<com.pride.summoner_searcher_api.dto.CohortExtractionReportDto?> {
        val report = cohortBenchmarkService?.getPublicCohortReport(
            region = region,
            targetPatch = patch
        )
        return ResponseEntity.ok(report)
    }

    /**
     * Returns persisted de-identified cohort benchmark cells for [region] and optional [patch].
     */
    @GetMapping("/cohorts/{region}")
    fun getCohortBenchmarks(
        @PathVariable region: String,
        @org.springframework.web.bind.annotation.RequestParam(required = false) patch: String? = null
    ): ResponseEntity<List<com.pride.summoner_searcher_api.dto.CohortBenchmarkCellDto>> {
        val cells = cohortBenchmarkService?.getPersistedCohortCells(region, patch) ?: emptyList()
        return ResponseEntity.ok(cells)
    }
}
