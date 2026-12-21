package com.pride.summoner_searcher_api.dto

import com.fasterxml.jackson.annotation.JsonIgnoreProperties
import java.time.Instant

/**
 * De-identified percentile distribution (P25, Median/P50, P75, IQR) for a single metric
 * within a (region, patch, queueId=420, tier, role) cohort cell.
 *
 * Strictly separates lane-only CS metrics ([includesJungleCamps] = false, matching the 114/120
 * theoretical lane minion spawn ceiling) from total CS metrics ([includesJungleCamps] = true,
 * compatible with pro total-CS benchmarks where jungle camps are included). The two are never mixed.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class CohortPercentileDistributionDto(
    val metricKey: String,
    val unit: String,
    val includesJungleCamps: Boolean = false,
    val theoreticalSupplyCeiling: Int? = null,
    val sampleGames: Int = 0,
    val distinctPlayers: Int = 0,
    val p25: Double? = null,
    val median: Double? = null,
    val p75: Double? = null,
    val iqr: Double? = null
)

/**
 * Bundle of separated cohort metrics for a (tier, role) cell.
 *
 * - [laneCsAt10]: Primary CS@10 metric in RAW lane minions (`challenges.laneMinionsFirst10Minutes`
 *   or timeline 10m `minionsKilled`), never percentages and never mixed with jungle camps.
 *   Carries [CohortPercentileDistributionDto.theoreticalSupplyCeiling] (`114` pre-16.1, `120` for 16.1+/26.1+)
 *   as the lane-only theoretical spawn cutoff, while bands (`p25`, `median`, `p75`) are chosen purely from
 *   sufficient actual `(tier, role)` data (never fixed guesses).
 * - [laneOnlyCsPerMin]: End-of-game lane minions per minute (`totalMinionsKilled / durationMin`).
 * - [totalCsPerMinWithCamps] & [timelineTotalCsAt10WithCamps]: Separate total-CS reference metrics that include
 *   `neutralMinionsKilled` / `jungleMinionsKilled` (`includesJungleCamps = true`) for pro total-CS comparison.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class CohortMetricsBundleDto(
    val laneCsAt10: CohortPercentileDistributionDto = CohortPercentileDistributionDto(
        metricKey = "laneCsAt10",
        unit = "lane_cs",
        includesJungleCamps = false
    ),
    val laneOnlyCsPerMin: CohortPercentileDistributionDto = CohortPercentileDistributionDto(
        metricKey = "laneOnlyCsPerMin",
        unit = "lane_cs_per_min",
        includesJungleCamps = false
    ),
    val totalCsPerMinWithCamps: CohortPercentileDistributionDto = CohortPercentileDistributionDto(
        metricKey = "totalCsPerMinWithCamps",
        unit = "total_cs_per_min_including_camps",
        includesJungleCamps = true
    ),
    val timelineTotalCsAt10WithCamps: CohortPercentileDistributionDto = CohortPercentileDistributionDto(
        metricKey = "timelineTotalCsAt10WithCamps",
        unit = "total_cs_at_10m_including_camps",
        includesJungleCamps = true
    ),
    val goldPerMin: CohortPercentileDistributionDto = CohortPercentileDistributionDto(
        metricKey = "goldPerMin",
        unit = "gold_per_min",
        includesJungleCamps = false
    ),
    val damagePerMin: CohortPercentileDistributionDto = CohortPercentileDistributionDto(
        metricKey = "damagePerMin",
        unit = "damage_per_min",
        includesJungleCamps = false
    ),
    val visionScorePerMin: CohortPercentileDistributionDto = CohortPercentileDistributionDto(
        metricKey = "visionScorePerMin",
        unit = "vision_score_per_min",
        includesJungleCamps = false
    ),
    val killParticipation: CohortPercentileDistributionDto = CohortPercentileDistributionDto(
        metricKey = "killParticipation",
        unit = "ratio_0_to_1",
        includesJungleCamps = false
    ),
    val deathsPerGame: CohortPercentileDistributionDto = CohortPercentileDistributionDto(
        metricKey = "deathsPerGame",
        unit = "deaths",
        includesJungleCamps = false
    ),
    val timeSpentDeadShare: CohortPercentileDistributionDto = CohortPercentileDistributionDto(
        metricKey = "timeSpentDeadShare",
        unit = "ratio_0_to_1",
        includesJungleCamps = false
    )
)

/**
 * Compact, de-identified cohort benchmark cell for a single (region, patch, queueId=420, tier, role).
 * Contains zero PUUIDs, summoner names, or raw match IDs.
 *
 * Enforces the quality gate: [passesQualityGate] and [colorBandsEnabled] are `true` ONLY when
 * [distinctPlayers] >= [minPlayersRequired] (50) AND [eligibleGames] >= [minGamesRequired] (200).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class CohortBenchmarkCellDto(
    val region: String,
    val patch: String,
    val patchSelectionSource: String = "LATEST_CACHED_PATCH_IN_REDIS",
    val queueId: Int = 420,
    val tier: String,
    val role: String,
    val distinctPlayers: Int,
    val eligibleGames: Int,
    val maxGamesPerPlayerCap: Int,
    val excludedOverPlayerCapGames: Int,
    val minPlayersRequired: Int = MIN_PLAYERS_FOR_QUALITY_GATE,
    val minGamesRequired: Int = MIN_GAMES_FOR_QUALITY_GATE,
    val passesQualityGate: Boolean,
    val colorBandsEnabled: Boolean,
    val qualityGateStatus: String,
    val earliestRankSnapshotAt: Instant? = null,
    val latestRankSnapshotAt: Instant? = null,
    val computedAt: Instant,
    val metrics: CohortMetricsBundleDto
) {
    companion object {
        const val MIN_PLAYERS_FOR_QUALITY_GATE = 50
        const val MIN_GAMES_FOR_QUALITY_GATE = 200
        const val DEFAULT_MAX_GAMES_PER_PLAYER = 10
    }
}

/**
 * Cache-only inventory and coverage report for a region.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class CohortCacheInventoryDto(
    val region: String,
    val scannedAt: Instant,
    val scanKeyCapPerNamespace: Int = 2_000,
    val maxRankSnapshotAgeHours: Long = 168,
    val maxMatchAgeHours: Long = 336,
    val maxMatchToSnapshotSkewHours: Long = 168,
    val cachedProfileCount: Int,
    val profilesWithSoloQueueRankSnapshot: Int,
    val excludedStaleRankSnapshots: Int = 0,
    val cachedChallengerLeaderboardPlayers: Int,
    val totalDistinctRankedPlayersInCache: Int,
    val ranksByTier: Map<String, Int>,
    val cachedMatchCount: Int,
    val cachedTimelineCount: Int,
    val matchesByPatch: Map<String, Int>,
    val latestCachedPatch: String? = null,
    val selectedTargetPatch: String?,
    val patchSelectionSource: String = "LATEST_CACHED_PATCH_IN_REDIS",
    val soloQueue420MatchesOnTargetPatch: Int,
    val excludedNonSoloQueueMatches: Int,
    val excludedMissingGameVersionMatches: Int,
    val excludedOtherPatchMatches: Int,
    val excludedShortOrRemakeMatches: Int,
    val excludedStaleOrUnboundedMatches: Int = 0,
    val topMidBotParticipantCandidates: Int,
    val excludedOtherRoleParticipants: Int,
    val participantsWithRankSnapshot: Int,
    val participantsWithoutRankSnapshot: Int,
    val excludedParticipantsOutsideSnapshotWindow: Int = 0,
    val deduplicatedParticipantEntries: Int,
    val excludedOverPlayerCapSamples: Int,
    val eligibleCohortSamples: Int,
    val distinctEligibleCohortPlayers: Int,
    val cellsTotal: Int,
    val cellsPassingQualityGate: Int
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class MethodRateLimitSnapshotDto(
    val endpointKey: String,
    val methodRateLimitHeader: String?,
    val methodRateLimitCountHeader: String?,
    val activeBuckets: List<String>,
    val hasHeadroomForLowPriority: Boolean,
    val lastUpdatedAt: Instant?
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class RateLimitVerificationSnapshotDto(
    val region: String,
    val appLimitsVerifiedFromHeaders: Boolean,
    val appRateLimitHeader: String?,
    val appRateLimitCountHeader: String?,
    val activeAppBuckets: List<String>,
    val appHasHeadroomForLowPriority: Boolean,
    val methodLimitsByEndpoint: Map<String, MethodRateLimitSnapshotDto>,
    val verifiedMethodEndpoints: Set<String> = emptySet(),
    val missingRequiredMethodEndpoints: Set<String> = emptySet(),
    val lastRateLimitType: String? = null,
    val serviceRateLimitActive: Boolean = false,
    val foregroundYieldActive: Boolean = false,
    val lowPriorityCapRatio: Double,
    val userRequestYieldWindowMs: Long,
    val activeUserRequests: Int,
    val lastHighPriorityRequestAt: Instant?,
    val retryAfterUntil: Instant?,
    val networkCollectionEnabled: Boolean,
    val readyForLowPriorityNetworkCollection: Boolean
)

/**
 * Live JVM + Linux cgroup container memory headroom telemetry and safety gate status for the 512MB container.
 * Stops/yields low-priority work before memory utilization approaches the container cap (no paid plan upgrade required).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class MemoryHeadroomSnapshotDto(
    val measuredAt: Instant,
    val memoryMeasurementSource: String,
    val configuredContainerLimitBytes: Long = 536_870_912L,
    val cgroupMemoryCurrentBytes: Long? = null,
    val cgroupMemoryMaxBytes: Long? = null,
    val jvmHeapUsedBytes: Long,
    val jvmHeapCommittedBytes: Long,
    val jvmHeapUnusedCommittedBytes: Long = (jvmHeapCommittedBytes - jvmHeapUsedBytes).coerceAtLeast(0L),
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
    val estimatedNativeResidualBytes: Long = 0L,
    val effectiveMemoryUsedBytes: Long,
    val effectiveMemoryLimitBytes: Long,
    val jvmHeapUtilizationRatio: Double,
    val containerUtilizationRatio: Double,
    val effectiveUtilizationRatio: Double,
    val maxAllowedUtilizationRatio: Double = 0.78,
    val minRequiredFreeBytes: Long = 67_108_864L,
    val estimatedFreeHeadroomBytes: Long,
    val hasHeadroomForLowPriority: Boolean,
    val nearCapStopTriggered: Boolean = !hasHeadroomForLowPriority,
    val scanKeyCapPerNamespace: Int = 500,
    val profileScanChunkSize: Int = 10,
    val snapshotScanChunkSize: Int = 25,
    val matchScanChunkSize: Int = 10,
    val maxInMemoryParticipantSamples: Int = 6_000
)

/**
 * Compact timestamped Solo Queue current-rank snapshot cached at `cohort:rank:snapshot:{region}:{puuid}`.
 * Never fabricates historical rank; carries explicit [snapshotAt] enforced against freshness & match-proximity bounds.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class CohortRankSnapshotDto(
    val puuid: String,
    val region: String,
    val tier: String,
    val rank: String? = null,
    val leaguePoints: Int? = null,
    val queueType: String = "RANKED_SOLO_5x5",
    val snapshotAt: Instant
)

/**
 * Per-(tier, role) cell progress toward the quality gate (`50` distinct players + `200` eligible games).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class CohortCellProgressDto(
    val tier: String,
    val role: String,
    val distinctPlayers: Int,
    val eligibleGames: Int,
    val targetPlayers: Int = CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE,
    val targetGames: Int = CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE,
    val passesQualityGate: Boolean,
    val deficitPlayers: Int,
    val deficitGames: Int
)

/**
 * Resumable, checkpointed state for the LOW-priority cohort collector (`cohort:collector:checkpoint:{region}:{patch}`).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class CohortCollectorCheckpointDto(
    val region: String,
    val targetPatch: String?,
    val patchSelectionSource: String,
    val queueId: Int = 420,
    val roles: List<String> = listOf("TOP", "MIDDLE", "BOTTOM"),
    val maxGamesPerPlayerCap: Int = CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER,
    val targetPlayersPerCell: Int = CohortBenchmarkCellDto.MIN_PLAYERS_FOR_QUALITY_GATE,
    val targetGamesPerCell: Int = CohortBenchmarkCellDto.MIN_GAMES_FOR_QUALITY_GATE,
    val processedPuuids: Set<String> = emptySet(),
    val pendingCandidatePuuids: List<String> = emptyList(),
    val processedMatchIds: Set<String> = emptySet(),
    val playerCellGameCounts: Map<String, Int> = emptyMap(),
    val cellProgress: Map<String, CohortCellProgressDto> = emptyMap(),
    val cellsPassingQualityGate: Int = 0,
    val targetCellsCount: Int = 30,
    val totalNetworkCallsMade: Int = 0,
    val fetchedRankSnapshots: Int = 0,
    val fetchedMatchIdLists: Int = 0,
    val fetchedMatches: Int = 0,
    val yieldedToForegroundCount: Int = 0,
    val pausedForRetryAfterCount: Int = 0,
    val pausedForHeadroomCount: Int = 0,
    val pausedForMemoryHeadroomCount: Int = 0,
    val sessionProductiveBatchesCompleted: Int = 0,
    val maxSessionProductiveBatches: Int = 0,
    val sessionNetworkCallsMade: Int = 0,
    val maxSessionNetworkCalls: Int = 0,
    val lastStopReason: String = "INITIALIZED",
    val startedAt: Instant,
    val updatedAt: Instant
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class CollectorSessionMemoryPointDto(
    val phase: String,
    val batchIndex: Int,
    val totalRiotNetworkCalls: Int,
    val timestampEpochMs: Long,
    val cgroupCurrentMiB: Double,
    val cgroupPeakMiB: Double? = null,
    val cgroupAnonMiB: Double,
    val cgroupFileCacheMiB: Double,
    val heapUsedMiB: Double,
    val heapCommittedMiB: Double,
    val heapUnusedCommittedMiB: Double,
    val metaspaceUsedMiB: Double,
    val metaspaceCommittedMiB: Double,
    val directBuffersUsedMiB: Double,
    val nativeResidualMiB: Double,
    val nativeAnonResidualMiB: Double
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class CollectorSessionMemoryDeltaDto(
    val postGcCaptured: Boolean = false,
    val startAnonMiB: Double,
    val peakCurrentMiB: Double,
    val endPreGcAnonMiB: Double? = null,
    val endPostGcAnonMiB: Double? = null,
    val totalRetainedAnonPreGcMiB: Double? = null,
    val totalRetainedAnonPostGcMiB: Double? = null,
    val reclaimedByEndFullGcMiB: Double? = null,
    val deltaHeapUsedPreGcMiB: Double? = null,
    val deltaHeapCommittedPreGcMiB: Double? = null,
    val deltaNativeAnonResidualPreGcMiB: Double? = null,
    val deltaHeapUsedPostGcMiB: Double? = null,
    val deltaHeapCommittedPostGcMiB: Double? = null,
    val deltaMetaspaceCommittedMiB: Double? = null,
    val deltaNativeAnonResidualPostGcMiB: Double? = null
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class CohortCollectorStatusDto(
    val region: String,
    val targetPatch: String?,
    val runningInProcess: Boolean,
    val overnightSessionArmed: Boolean = false,
    val stopRequested: Boolean = false,
    val executionMode: String = "SAME_PROCESS_GUARDED",
    val action: String = "STATUS",
    val message: String,
    val activeBatchIndex: Int = 0,
    val productiveBatchesCompleted: Int = 0,
    val pauseCyclesCount: Int = 0,
    val consecutivePauseCycles: Int = 0,
    val maxBatchesConfigured: Int = 0,
    val maxPauseCyclesConfigured: Int = 240,
    val batchSizeConfigured: Int = 25,
    val pauseDelayMsConfigured: Long = 2_500L,
    val sessionProductiveBatchesCompleted: Int = 0,
    val maxSessionProductiveBatchesConfigured: Int = 0,
    val sessionNetworkCallsMade: Int = 0,
    val maxSessionNetworkCallsConfigured: Int = 0,
    val lastRunStartedAt: Instant? = null,
    val lastRunCompletedAt: Instant? = null,
    val rateLimitVerification: RateLimitVerificationSnapshotDto,
    val memoryHeadroom: MemoryHeadroomSnapshotDto? = null,
    val checkpoint: CohortCollectorCheckpointDto? = null,
    val sessionMemorySeries: List<CollectorSessionMemoryPointDto> = emptyList(),
    val sessionMemoryDelta: CollectorSessionMemoryDeltaDto? = null,
    /** True for an admin-armed continuous session: no session caps, only an explicit stop disarms. */
    val continuousMode: Boolean = false,
    /** Continuous mode: earliest auto-resume instant while idling or backing off after errors (null = next tick). */
    val nextAutoResumeNotBefore: Instant? = null,
    /** Continuous mode: consecutive batch exceptions driving the exponential backoff (reset on a productive batch). */
    val consecutiveErrorAborts: Int = 0,
    /** Last automatic bounded diagnostic probe run by a continuous session. */
    val lastAutoProbeAt: Instant? = null
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class CohortRateLimitProbeResultDto(
    val region: String,
    val probeStatus: String,
    val executionMode: String = "SAME_PROCESS_BOUNDED_PROBE",
    val seedSource: String = "NONE",
    val seedPuuidUsed: Boolean = false,
    val seedMatchIdUsed: Boolean = false,
    val maxCallsPerEndpoint: Int = 1,
    val maxHttpAttemptsPerEndpoint: Int = 1,
    val maxRetriesConfigured: Int = 0,
    val totalProbeCallsMade: Int = 0,
    val totalHttpAttemptsMade: Int = 0,
    val httpAttemptsByEndpoint: Map<String, Int> = emptyMap(),
    val stoppedOnRateLimit429: Boolean = false,
    val endpointOutcomes: Map<String, String> = emptyMap(),
    val probedAt: Instant,
    val rateLimitVerification: RateLimitVerificationSnapshotDto,
    val memoryHeadroom: MemoryHeadroomSnapshotDto? = null,
    val checkpoint: CohortCollectorCheckpointDto? = null,
    val notes: List<String> = emptyList()
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class CohortExtractionReportDto(
    val reportSource: String = "FRESH_BOUNDED_EXTRACTION",
    val inventory: CohortCacheInventoryDto,
    val rateLimitVerification: RateLimitVerificationSnapshotDto,
    val memoryHeadroom: MemoryHeadroomSnapshotDto? = null,
    val cells: List<CohortBenchmarkCellDto>,
    val methodologyNotes: List<String>
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class CohortCachedPlayerIngestionResultDto(
    val region: String,
    val targetPatch: String?,
    val status: String,
    val playerHash: String? = null,
    val tier: String? = null,
    val inspectedMatchIdsCount: Int = 0,
    val qualifiedSamplesExtracted: Int = 0,
    val netNewSamplesPersisted: Int = 0,
    val updatedCells: List<CohortBenchmarkCellDto> = emptyList(),
    val excludedWrongPatchMatches: Int = 0,
    val excludedStaleOrSkewMatches: Int = 0,
    val excludedNonSoloOrRemakeMatches: Int = 0,
    val excludedIneligibleRoleMatches: Int = 0,
    val missingOrUncachedMatches: Int = 0,
    val memoryHeadroom: MemoryHeadroomSnapshotDto? = null,
    val notes: List<String> = emptyList()
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class RegionIndexedPlayerCountDto(
    val region: String,
    val indexedPlayerCount: Long,
    val latestSeenAt: Instant? = null
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class IdentityIndexCoverageSummaryDto(
    val totalIndexedPlayersGlobal: Long = 0L,
    val targetRegionIndexedPlayers: Long = 0L,
    val byRegion: List<RegionIndexedPlayerCountDto> = emptyList(),
    val queryComplexityNote: String = "O(rows) SQL aggregate GROUP BY LOWER(TRIM(region)); no candidate list materialized."
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class RegionSeasonStatsCompletenessDto(
    val region: String,
    val seasonYear: Int,
    val queueId: Int = 420,
    val currentSchemaVersion: Int = 1,
    val maxTrackedMatchIdsCapPerPlayer: Int = 2_100,
    val trackedViewedPlayers: Long = 0L,
    val completeHistoryPlayers: Long = 0L,
    val partialHistoryPlayers: Long = 0L,
    val cappedHistoryPlayers: Long = 0L,
    val staleSchemaVersionPlayers: Long = 0L,
    val totalFoldedSeasonGames: Long = 0L,
    val totalPendingGapGames: Long = 0L,
    val latestUpdatedAt: Instant? = null
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class SeasonHistoryCompletenessSummaryDto(
    val seasonYear: Int,
    val queueId: Int = 420,
    val targetRegionStats: RegionSeasonStatsCompletenessDto,
    val byRegion: List<RegionSeasonStatsCompletenessDto> = emptyList()
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class BenchmarkQualitySummaryDto(
    val region: String,
    val targetPatch: String?,
    val persistedCellsCount: Int = 0,
    val cellsPassingQualityGate: Int = 0,
    val targetCellsCount: Int = 30
)

/**
 * Operator read-only aggregate coverage report separating:
 * 1. Broad searchable player identity discovery (`indexed_players`),
 * 2. Durable current-year Ranked Solo (`queueId = 420`) history completeness for viewed players (`player_season_stats`),
 * 3. Current-patch cohort benchmark cell quality (`cohort_benchmark_cells`).
 *
 * Returns scalar aggregates only (zero candidate list materialization, zero Riot API calls, zero Redis SCANs).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class CohortDiscoveryAndSeasonCoverageDto(
    val region: String,
    val measuredAt: Instant,
    val identityIndexCoverage: IdentityIndexCoverageSummaryDto,
    val seasonHistoryCompleteness: SeasonHistoryCompletenessSummaryDto,
    val benchmarkQualitySummary: BenchmarkQualitySummaryDto,
    val memoryHeadroom: MemoryHeadroomSnapshotDto? = null
)

