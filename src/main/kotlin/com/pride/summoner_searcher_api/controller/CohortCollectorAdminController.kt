package com.pride.summoner_searcher_api.controller

import com.pride.summoner_searcher_api.annotation.CurrentUser
import com.pride.summoner_searcher_api.dto.CohortCachedPlayerIngestionResultDto
import com.pride.summoner_searcher_api.dto.CohortCollectorStatusDto
import com.pride.summoner_searcher_api.dto.CohortDiscoveryAndSeasonCoverageDto
import com.pride.summoner_searcher_api.dto.CohortRateLimitProbeResultDto
import com.pride.summoner_searcher_api.model.User
import com.pride.summoner_searcher_api.scheduler.OvernightCohortCollectorRunner
import com.pride.summoner_searcher_api.service.CohortBenchmarkService
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.server.ResponseStatusException

/**
 * Operator endpoints for the LOW-priority cohort benchmark collector.
 *
 * Access requires a valid JWT (`Authorization: Bearer <token>`) for a user whose persisted
 * `role` is `ADMIN`. This is enforced twice: by `SecurityConfig` (`/api/admin/` + `hasRole("ADMIN")`)
 * and by [requireAdmin] here, so a future filter-chain change cannot silently expose the collector.
 *
 * All endpoints run inside the live backend JVM and therefore share the in-process
 * `RiotApiRateLimiter` verification state and the memory guard with foreground traffic.
 */
@RestController
@RequestMapping("/api/admin/cohorts/{region}/collector")
class CohortCollectorAdminController(
    private val runner: OvernightCohortCollectorRunner,
    private val cohortBenchmarkService: CohortBenchmarkService
) {

    /** Live collector status (in-memory rate-limit verification, memory guard, checkpoint, continuous state). */
    @GetMapping("/status")
    fun getStatus(
        @CurrentUser user: User?,
        @PathVariable region: String,
        @RequestParam(required = false) patch: String? = null
    ): ResponseEntity<CohortCollectorStatusDto> {
        requireAdmin(user)
        return ResponseEntity.ok(runner.getStatus(region = region, targetPatch = patch))
    }

    /**
     * Arms the continuous collector for [region]. The armed session is persisted and keeps
     * resuming (following the latest patch) until [stop] is called; it is re-armed automatically
     * after restarts/deploys. Each chunk still passes the unchanged rate-limit and memory guards.
     */
    @PostMapping("/start")
    fun start(
        @CurrentUser user: User?,
        @PathVariable region: String,
        @RequestParam(defaultValue = "2") maxBatches: Int = 2,
        @RequestParam(defaultValue = "5") batchSize: Int = 5,
        @RequestParam(defaultValue = "2500") pauseDelayMs: Long = 2_500L,
        @RequestParam(defaultValue = "240") maxPauseCycles: Int = 240,
        @RequestParam(name = "seedPuuid", required = false) seedPuuids: List<String>? = null
    ): ResponseEntity<CohortCollectorStatusDto> {
        val admin = requireAdmin(user)
        val status = runner.startContinuous(
            region = region,
            maxBatchesPerChunk = maxBatches,
            batchSize = batchSize,
            pauseDelayMs = pauseDelayMs,
            maxPauseCycles = maxPauseCycles,
            seedPuuids = seedPuuids.orEmpty(),
            armedBy = admin.email
        )
        return ResponseEntity.ok(status)
    }

    /** Disarms the collector (including the persisted continuous session) and stops the running chunk. */
    @PostMapping("/stop")
    fun stop(
        @CurrentUser user: User?,
        @PathVariable region: String,
        @RequestParam(required = false) patch: String? = null
    ): ResponseEntity<CohortCollectorStatusDto> {
        requireAdmin(user)
        return ResponseEntity.ok(runner.requestStop(region = region, targetPatch = patch))
    }

    /**
     * Bounded diagnostic probe: at most one LOW-priority call per missing required endpoint so the
     * Riot app/method rate-limit headers can be observed before bulk network collection.
     */
    @PostMapping("/probe")
    fun probe(
        @CurrentUser user: User?,
        @PathVariable region: String,
        @RequestParam(required = false) patch: String? = null,
        @RequestParam(required = false) seedPuuid: String? = null,
        @RequestParam(required = false) seedMatchId: String? = null
    ): ResponseEntity<CohortRateLimitProbeResultDto> {
        requireAdmin(user)
        val result = runner.runDiagnosticProbeGuarded(
            region = region,
            targetPatch = patch,
            seedPuuid = seedPuuid,
            seedMatchId = seedMatchId
        )
        return ResponseEntity.ok(result)
    }

    /**
     * Cache-only ingestion of one cached player and at most 10 exact cached match IDs.
     * Zero Riot API calls, zero Redis SCANs, zero checkpoint/queue modifications.
     */
    @PostMapping("/ingest-cached")
    fun ingestCached(
        @CurrentUser user: User?,
        @PathVariable region: String,
        @RequestParam puuid: String,
        @RequestParam(required = false) patch: String? = null,
        @RequestParam(name = "matchId", required = false) matchIds: List<String>? = null
    ): ResponseEntity<CohortCachedPlayerIngestionResultDto> {
        requireAdmin(user)
        val result = cohortBenchmarkService.ingestCachedPlayerByExactIds(
            region = region,
            puuid = puuid,
            targetPatch = patch,
            explicitMatchIds = matchIds.orEmpty()
        )
        return ResponseEntity.ok(result)
    }

    /** Read-only aggregate of identity index, season-history completeness and cohort cell quality. */
    @GetMapping("/coverage-summary")
    fun coverageSummary(
        @CurrentUser user: User?,
        @PathVariable region: String,
        @RequestParam(required = false) seasonYear: Int? = null
    ): ResponseEntity<CohortDiscoveryAndSeasonCoverageDto> {
        requireAdmin(user)
        return ResponseEntity.ok(
            cohortBenchmarkService.getDiscoveryAndSeasonCoverageSummary(
                region = region,
                seasonYear = seasonYear
            )
        )
    }

    private fun requireAdmin(user: User?): User {
        if (user == null) {
            throw ResponseStatusException(HttpStatus.UNAUTHORIZED, "Authentication required")
        }
        if (user.role.trim().uppercase() != ADMIN_ROLE) {
            throw ResponseStatusException(HttpStatus.FORBIDDEN, "Admin access required")
        }
        return user
    }

    private companion object {
        const val ADMIN_ROLE = "ADMIN"
    }
}
