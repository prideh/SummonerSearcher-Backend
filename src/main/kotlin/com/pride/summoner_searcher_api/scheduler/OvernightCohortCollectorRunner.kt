package com.pride.summoner_searcher_api.scheduler

import com.pride.summoner_searcher_api.dto.CohortBenchmarkCellDto
import com.pride.summoner_searcher_api.dto.CohortCollectorCheckpointDto
import com.pride.summoner_searcher_api.dto.CohortCollectorStatusDto
import com.pride.summoner_searcher_api.dto.CohortRateLimitProbeResultDto
import com.pride.summoner_searcher_api.dto.CollectorSessionMemoryDeltaDto
import com.pride.summoner_searcher_api.dto.CollectorSessionMemoryPointDto
import com.pride.summoner_searcher_api.dto.RateLimitVerificationSnapshotDto
import com.pride.summoner_searcher_api.service.CohortBenchmarkService
import com.pride.summoner_searcher_api.service.RawMemorySample
import com.pride.summoner_searcher_api.service.SystemTimeProvider
import com.pride.summoner_searcher_api.service.TimeProvider
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.ApplicationArguments
import org.springframework.boot.ApplicationRunner
import org.springframework.stereotype.Component
import java.time.Instant
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.math.roundToLong

/**
 * Same-process, guarded, resumable LOW-priority cohort collector coordinator.
 *
 * Runs inside the SAME backend JVM process that serves foreground HTTP requests and runs
 * [ChallengerCacheWarmer], so it shares the live in-memory [com.pride.summoner_searcher_api.service.RiotApiRateLimiter]:
 * - Observes real `X-App-Rate-Limit`, `X-Method-Rate-Limit`, and `X-Rate-Limit-Type` headers populated by
 *   same-process traffic (avoiding separate-JVM empty-limiter bootstrap deadlocks).
 * - Observes live process-local `activeUserRequests` and `foregroundYieldActive` counters in real time.
 * - Keeps network collection OFF by default (`cohort.network-collection.enabled=false`) until actual
 *   App + Method headers and headroom are verified.
 * - Never promises guaranteed morning coverage; zero paid AI or paid API calls.
 *
 * Continuous mode ([startContinuous], used by the admin HTTP endpoint):
 * - No per-session batch / network-call caps; the rate-limit, foreground-yield, Retry-After and memory guards
 *   in [CohortBenchmarkService] and [com.pride.summoner_searcher_api.service.RiotApiRateLimiter] are unchanged.
 * - Only an explicit [requestStop] disarms. "Nothing to do" outcomes idle for [CONTINUOUS_IDLE_RECHECK_MS],
 *   batch exceptions back off exponentially (capped at [CONTINUOUS_ERROR_BACKOFF_MAX_MS]), and missing
 *   rate-limit verification triggers the bounded diagnostic probe at most every [CONTINUOUS_AUTO_PROBE_INTERVAL_MS].
 * - The armed session is persisted via [CohortCollectorSessionStore] and re-armed [rearmDelayMs] after boot,
 *   which is longer than the deploy candidate's health-check window, so a short-lived candidate never re-arms.
 */
@Component
class OvernightCohortCollectorRunner(
    private val cohortBenchmarkService: CohortBenchmarkService,
    private val sessionStore: CohortCollectorSessionStore,
    private val timeProvider: TimeProvider = SystemTimeProvider(),
    @Value("\${cohort.collector.rearm-delay-ms:300000}")
    private val rearmDelayMs: Long = DEFAULT_REARM_DELAY_MS
) : ApplicationRunner {

    private val logger = LoggerFactory.getLogger(javaClass)
    private val scopeJob: Job = SupervisorJob()
    private val scope = CoroutineScope(scopeJob + Dispatchers.Default)
    private val running = AtomicBoolean(false)
    private val probeRunning = AtomicBoolean(false)
    private val stopRequested = AtomicBoolean(false)
    private val overnightSessionArmed = AtomicBoolean(false)
    private val persistedSessionRestoreDone = AtomicBoolean(false)
    private val bootedAtMs: Long = timeProvider.now()

    /** True while the armed session is an uncapped continuous session (see class doc). */
    @Volatile
    private var continuousSession: Boolean = false

    /** Continuous mode: no auto-resume before this instant (idle re-check after "nothing to do" outcomes). */
    @Volatile
    private var continuousIdleUntilMs: Long = 0L

    /** Continuous mode: no auto-resume before this instant (exponential backoff after batch exceptions). */
    @Volatile
    private var continuousErrorBackoffUntilMs: Long = 0L

    @Volatile
    private var consecutiveErrorAborts: Int = 0

    @Volatile
    private var lastAutoProbeAtMs: Long? = null

    @Volatile
    private var activeRegion: String = "euw1"

    @Volatile
    private var activeTargetPatch: String? = null

    @Volatile
    private var activeBatchIndex: Int = 0

    @Volatile
    private var productiveBatchesCompleted: Int = 0

    @Volatile
    private var pauseCyclesCount: Int = 0

    @Volatile
    private var consecutivePauseCycles: Int = 0

    @Volatile
    private var maxBatchesConfigured: Int = DEFAULT_MAX_BATCHES_PER_CHUNK

    @Volatile
    private var maxPauseCyclesConfigured: Int = 240

    @Volatile
    private var batchSizeConfigured: Int = DEFAULT_BATCH_SIZE

    @Volatile
    private var pauseDelayMsConfigured: Long = 2_500L

    @Volatile
    private var sessionProductiveBatchesCompleted: Int = 0

    @Volatile
    private var maxSessionProductiveBatchesConfigured: Int = DEFAULT_MAX_SESSION_PRODUCTIVE_BATCHES

    @Volatile
    private var sessionBaselineNetworkCalls: Int = 0

    @Volatile
    private var sessionNetworkCallsMade: Int = 0

    @Volatile
    private var maxSessionNetworkCallsConfigured: Int = DEFAULT_MAX_SESSION_NETWORK_CALLS

    @Volatile
    private var lastRunStartedAt: Instant? = null

    @Volatile
    private var lastRunCompletedAt: Instant? = null

    private val sessionMemoryLock = Any()
    private var sessionStartMemoryPoint: CollectorSessionMemoryPointDto? = null
    private val sessionBatchEndMemoryPoints = ArrayDeque<CollectorSessionMemoryPointDto>()
    private var sessionPeakMemoryPoint: CollectorSessionMemoryPointDto? = null
    private var sessionEndPreGcMemoryPoint: CollectorSessionMemoryPointDto? = null
    private var sessionEndPostGcMemoryPoint: CollectorSessionMemoryPointDto? = null
    private var oldGenGcCountAtSessionEndPreGc: Long? = null

    companion object {
        const val DEFAULT_MAX_BATCHES_PER_CHUNK = 2
        const val DEFAULT_BATCH_SIZE = 5
        const val DEFAULT_MAX_SESSION_PRODUCTIVE_BATCHES = 4
        const val DEFAULT_MAX_SESSION_NETWORK_CALLS = 60
        const val MAX_SESSION_MEMORY_POINTS = 32
        const val MEMORY_PHASE_SESSION_START = "SESSION_START"
        const val MEMORY_PHASE_BATCH_END = "BATCH_END"
        const val MEMORY_PHASE_SESSION_PEAK = "SESSION_PEAK"
        const val MEMORY_PHASE_SESSION_END_PRE_GC = "SESSION_END_PRE_GC"
        const val MEMORY_PHASE_SESSION_END_POST_GC = "SESSION_END_POST_GC"
        private const val BYTES_PER_MIB = 1_048_576.0
        const val STOP_REASON_SESSION_BATCH_CAP = "SESSION_BATCH_CAP_REACHED"
        const val STOP_REASON_SESSION_NETWORK_CALL_CAP = "SESSION_NETWORK_CALL_CAP_REACHED"
        const val STOP_REASON_SESSION_ERROR_ABORT = "SESSION_ERROR_ABORT"
        const val STOP_REASON_NON_CURRENT_PATCH_REFUSED = "NON_CURRENT_PATCH_REFUSED"
        const val STOP_REASON_STOPPED_BY_OPERATOR = "STOPPED_BY_OPERATOR"
        const val STOP_REASON_RATE_LIMIT_NOT_READY = "RATE_LIMIT_VERIFICATION_OR_HEADROOM_NOT_READY"

        /** Default post-boot delay before a persisted continuous session re-arms (> deploy BOOT_TIMEOUT_SECONDS=240). */
        const val DEFAULT_REARM_DELAY_MS = 300_000L
        /** Continuous mode: re-check interval after "nothing to do" outcomes (all cells satisfied, no candidates, ...). */
        const val CONTINUOUS_IDLE_RECHECK_MS = 600_000L
        /** Continuous mode: first backoff after a batch exception; doubles per consecutive failure. */
        const val CONTINUOUS_ERROR_BACKOFF_BASE_MS = 30_000L
        /** Continuous mode: maximum backoff after repeated batch exceptions. */
        const val CONTINUOUS_ERROR_BACKOFF_MAX_MS = 900_000L
        /** Continuous mode: minimum interval between automatic bounded diagnostic probes. */
        const val CONTINUOUS_AUTO_PROBE_INTERVAL_MS = 600_000L
        private const val SHUTDOWN_JOIN_TIMEOUT_MS = 5_000L

        /** Continuous mode: batch outcomes that mean "nothing to collect right now"; the session idles, then re-checks. */
        private val CONTINUOUS_IDLE_STOP_REASONS = setOf(
            "ALL_TARGET_CELLS_SATISFIED",
            "NO_CANDIDATES_REMAINING",
            "NETWORK_COLLECTION_DISABLED_BY_CONFIG",
            STOP_REASON_NON_CURRENT_PATCH_REFUSED
        )
        private val TERMINAL_STOP_REASONS = setOf(
            "ALL_TARGET_CELLS_SATISFIED",
            "NO_CANDIDATES_REMAINING",
            "NETWORK_COLLECTION_DISABLED_BY_CONFIG",
            STOP_REASON_RATE_LIMIT_NOT_READY,
            STOP_REASON_STOPPED_BY_OPERATOR,
            STOP_REASON_SESSION_BATCH_CAP,
            STOP_REASON_SESSION_NETWORK_CALL_CAP,
            STOP_REASON_SESSION_ERROR_ABORT,
            STOP_REASON_NON_CURRENT_PATCH_REFUSED
        )
    }

    override fun run(args: ApplicationArguments?) {
        if (args == null || !args.containsOption("collect-cohorts")) {
            return
        }

        val region = args.getOptionValues("collect-region")?.firstOrNull()?.lowercase()?.trim() ?: "euw1"
        val targetPatch = args.getOptionValues("collect-patch")?.firstOrNull()?.trim()?.takeIf { it.isNotBlank() }
        val maxBatches = args.getOptionValues("collect-max-batches")?.firstOrNull()?.toIntOrNull()?.coerceIn(1, 500) ?: DEFAULT_MAX_BATCHES_PER_CHUNK
        val batchSize = args.getOptionValues("collect-batch-size")?.firstOrNull()?.toIntOrNull()?.coerceIn(1, 200) ?: DEFAULT_BATCH_SIZE
        val pauseDelayMs = args.getOptionValues("collect-pause-ms")?.firstOrNull()?.toLongOrNull()?.coerceIn(0L, 60_000L) ?: 2_500L
        val maxPauseCycles = args.getOptionValues("collect-max-pause-cycles")?.firstOrNull()?.toIntOrNull()?.coerceIn(1, 10_000) ?: 240
        val maxTotalProductiveBatches = args.getOptionValues("collect-max-session-batches")?.firstOrNull()?.toIntOrNull()?.coerceIn(1, 500) ?: DEFAULT_MAX_SESSION_PRODUCTIVE_BATCHES
        val maxTotalNetworkCalls = args.getOptionValues("collect-max-session-network-calls")?.firstOrNull()?.toIntOrNull()?.coerceIn(1, 5_000) ?: DEFAULT_MAX_SESSION_NETWORK_CALLS

        // Start asynchronously in the SAME process so the web server and ChallengerCacheWarmer run normally
        startOrResumeGuarded(
            region = region,
            targetPatch = targetPatch,
            maxBatches = maxBatches,
            batchSize = batchSize,
            pauseDelayMs = pauseDelayMs,
            maxPauseCycles = maxPauseCycles,
            maxTotalProductiveBatches = maxTotalProductiveBatches,
            maxTotalNetworkCalls = maxTotalNetworkCalls,
            async = true
        )
    }

    /**
     * Arms an uncapped continuous session for [region], persists it via [sessionStore] so it survives restarts,
     * and starts the first chunk. Only [requestStop] disarms it. Authorization is the caller's responsibility
     * (the admin controller is protected by Spring Security `hasRole("ADMIN")`).
     *
     * Always targets the grounded current patch (no explicit patch), so the session follows patch rollovers.
     */
    fun startContinuous(
        region: String,
        maxBatchesPerChunk: Int = DEFAULT_MAX_BATCHES_PER_CHUNK,
        batchSize: Int = DEFAULT_BATCH_SIZE,
        pauseDelayMs: Long = 2_500L,
        maxPauseCycles: Int = 240,
        seedPuuids: List<String> = emptyList(),
        armedBy: String? = null,
        async: Boolean = true
    ): CohortCollectorStatusDto {
        val normalizedRegion = region.lowercase().trim()
        if (!cohortBenchmarkService.isValidRegion(normalizedRegion)) {
            return buildInvalidParamStatus(normalizedRegion, null, "Unsupported region '$normalizedRegion'.")
        }
        if (!areValidSeedPuuids(seedPuuids)) {
            return buildInvalidParamStatus(normalizedRegion, null, invalidSeedPuuidsMessage())
        }
        if (running.get() && activeRegion != normalizedRegion) {
            return getStatus(
                region = activeRegion,
                action = "ALREADY_RUNNING_OTHER_REGION",
                customMessage = "Collector is running for region '$activeRegion'; stop it before arming '$normalizedRegion'."
            )
        }

        val config = ContinuousCollectorSessionConfig(
            region = normalizedRegion,
            maxBatchesPerChunk = maxBatchesPerChunk.coerceIn(1, 500),
            batchSize = batchSize.coerceIn(1, 200),
            pauseDelayMs = pauseDelayMs.coerceIn(0L, 60_000L),
            maxPauseCycles = maxPauseCycles.coerceIn(1, 10_000),
            armedAt = Instant.ofEpochMilli(timeProvider.now()),
            armedBy = armedBy
        )
        // Persist first: if arming cannot be made durable, the request fails instead of silently
        // producing a session that disappears on the next deploy.
        sessionStore.save(config)
        persistedSessionRestoreDone.set(true)
        armContinuousSession(config)
        logger.info(
            "[OvernightCollector] Continuous session armed for region={} by {} (batchSize={}, maxBatchesPerChunk={}, pauseDelayMs={}, maxPauseCycles={}).",
            normalizedRegion, armedBy ?: "unknown", config.batchSize, config.maxBatchesPerChunk, config.pauseDelayMs, config.maxPauseCycles
        )

        return startOrResumeInternal(
            region = normalizedRegion,
            targetPatch = null,
            maxBatches = config.maxBatchesPerChunk,
            batchSize = config.batchSize,
            pauseDelayMs = config.pauseDelayMs,
            maxPauseCycles = config.maxPauseCycles,
            maxTotalProductiveBatches = 0,
            maxTotalNetworkCalls = 0,
            seedPuuids = seedPuuids,
            async = async,
            isAutoResume = false,
            continuous = true
        )
    }

    /**
     * Sets in-memory state for an armed continuous session. Does not start a chunk; the caller or the next
     * [scheduledAutoResumeTick] does. Keeps the session armed even if the Redis process lock is currently held
     * elsewhere (e.g. a stale lock from the previous container), so the tick retries once it frees.
     */
    private fun armContinuousSession(config: ContinuousCollectorSessionConfig) {
        continuousSession = true
        stopRequested.set(false)
        activeRegion = config.region
        activeTargetPatch = null
        maxBatchesConfigured = config.maxBatchesPerChunk
        batchSizeConfigured = config.batchSize
        pauseDelayMsConfigured = config.pauseDelayMs
        maxPauseCyclesConfigured = config.maxPauseCycles
        maxSessionProductiveBatchesConfigured = 0
        maxSessionNetworkCallsConfigured = 0
        continuousIdleUntilMs = 0L
        continuousErrorBackoffUntilMs = 0L
        consecutiveErrorAborts = 0
        overnightSessionArmed.set(true)
    }

    /**
     * Re-arms a persisted continuous session once [rearmDelayMs] has elapsed since boot. The delay exceeds the
     * deploy candidate's health-check window, so a candidate container (same env, same database) exits before
     * it could re-arm; the Redis process lock additionally prevents two collectors per region.
     */
    private fun restorePersistedContinuousSessionIfDue() {
        if (persistedSessionRestoreDone.get()) return
        if (timeProvider.now() - bootedAtMs < rearmDelayMs) return
        val config = try {
            sessionStore.load()
        } catch (e: Exception) {
            logger.error("[OvernightCollector] Could not load the persisted continuous session; retrying on the next tick.", e)
            return
        }
        if (!persistedSessionRestoreDone.compareAndSet(false, true)) return
        if (config == null) return
        if (overnightSessionArmed.get() || running.get()) {
            logger.info("[OvernightCollector] Persisted continuous session not restored: the collector was already started in this process.")
            return
        }
        if (!cohortBenchmarkService.isValidRegion(config.region)) {
            logger.error("[OvernightCollector] Persisted continuous session has unsupported region '{}'; not re-arming.", config.region)
            return
        }
        armContinuousSession(config)
        logger.info(
            "[OvernightCollector] Re-armed persisted continuous session for region={} (armedAt={}, armedBy={}).",
            config.region, config.armedAt, config.armedBy ?: "unknown"
        )
    }

    /**
     * Continuous mode: when live rate-limit verification is missing (e.g. right after a restart, before foreground
     * traffic has hit every required endpoint), runs the existing bounded diagnostic probe at most once per
     * [CONTINUOUS_AUTO_PROBE_INTERVAL_MS]. Skipped while network collection is disabled or any backoff /
     * foreground yield is active.
     */
    private fun runAutoProbeIfVerificationMissing(region: String, snap: RateLimitVerificationSnapshotDto) {
        val verificationMissing = !snap.appLimitsVerifiedFromHeaders || snap.missingRequiredMethodEndpoints.isNotEmpty()
        if (!snap.networkCollectionEnabled || !verificationMissing) return
        if (snap.retryAfterUntil != null || snap.serviceRateLimitActive || snap.foregroundYieldActive || snap.activeUserRequests > 0) return
        val nowMs = timeProvider.now()
        val lastProbe = lastAutoProbeAtMs
        if (lastProbe != null && nowMs - lastProbe < CONTINUOUS_AUTO_PROBE_INTERVAL_MS) return
        lastAutoProbeAtMs = nowMs
        val result = runDiagnosticProbeGuarded(region = region)
        logger.info(
            "[OvernightCollector] Continuous session auto-probe for region={}: status={}, httpAttempts={}, missingAfter={}.",
            region, result.probeStatus, result.totalHttpAttemptsMade,
            result.rateLimitVerification.missingRequiredMethodEndpoints
        )
    }

    private fun scheduleContinuousErrorBackoff() {
        consecutiveErrorAborts++
        val exponent = (consecutiveErrorAborts - 1).coerceIn(0, 20)
        val backoffMs = (CONTINUOUS_ERROR_BACKOFF_BASE_MS shl exponent).coerceAtMost(CONTINUOUS_ERROR_BACKOFF_MAX_MS)
        continuousErrorBackoffUntilMs = timeProvider.now() + backoffMs
    }

    /** Session caps apply only to bounded (non-continuous) sessions. */
    private fun sessionCapReached(): Boolean {
        return !continuousSession && (
            sessionProductiveBatchesCompleted >= maxSessionProductiveBatchesConfigured ||
                sessionNetworkCallsMade >= maxSessionNetworkCallsConfigured
            )
    }

    private fun areValidSeedPuuids(seedPuuids: List<String>): Boolean {
        return seedPuuids.size <= CohortBenchmarkService.MAX_EXPLICIT_SEED_PUUIDS &&
            seedPuuids.all { cohortBenchmarkService.isValidCandidatePuuid(it) }
    }

    private fun invalidSeedPuuidsMessage(): String =
        "Invalid seedPuuid parameter (max ${CohortBenchmarkService.MAX_EXPLICIT_SEED_PUUIDS} non-blank PUUIDs of length <= ${CohortBenchmarkService.MAX_CANDIDATE_PUUID_LENGTH} without whitespace or commas)."

    /**
     * Cancels in-flight collector work on shutdown so the Redis process lock is released (in the run's `finally`)
     * instead of lingering until its TTL. Deliberately does NOT clear the persisted session or write
     * STOPPED_BY_OPERATOR: a continuous session must re-arm after the restart.
     */
    @PreDestroy
    fun shutdown() {
        runBlocking {
            withTimeoutOrNull(SHUTDOWN_JOIN_TIMEOUT_MS) { scopeJob.cancelAndJoin() }
        }
    }

    /**
     * Guarded same-process start/resume entrypoint for a BOUNDED session (CLI `--collect-cohorts` path).
     * Ensures at most one collector job runs at a time (in-process [AtomicBoolean] + Redis lock)
     * inside the same backend JVM sharing [com.pride.summoner_searcher_api.service.RiotApiRateLimiter].
     *
     * Initializes session-level hard caps ([maxTotalProductiveBatches] and [maxTotalNetworkCalls])
     * that periodic auto-resume ticks ([scheduledAutoResumeTick]) NEVER reset. For uncapped 24/7 collection
     * use [startContinuous].
     */
    fun startOrResumeGuarded(
        region: String = "euw1",
        targetPatch: String? = null,
        maxBatches: Int = DEFAULT_MAX_BATCHES_PER_CHUNK,
        batchSize: Int = DEFAULT_BATCH_SIZE,
        pauseDelayMs: Long = 2_500L,
        maxPauseCycles: Int = 240,
        maxTotalProductiveBatches: Int = DEFAULT_MAX_SESSION_PRODUCTIVE_BATCHES,
        maxTotalNetworkCalls: Int = DEFAULT_MAX_SESSION_NETWORK_CALLS,
        seedPuuids: List<String> = emptyList(),
        async: Boolean = true
    ): CohortCollectorStatusDto {
        return startOrResumeInternal(
            region = region,
            targetPatch = targetPatch,
            maxBatches = maxBatches,
            batchSize = batchSize,
            pauseDelayMs = pauseDelayMs,
            maxPauseCycles = maxPauseCycles,
            maxTotalProductiveBatches = maxTotalProductiveBatches,
            maxTotalNetworkCalls = maxTotalNetworkCalls,
            seedPuuids = seedPuuids,
            async = async,
            isAutoResume = false,
            continuous = false
        )
    }

    private fun startOrResumeInternal(
        region: String,
        targetPatch: String?,
        maxBatches: Int,
        batchSize: Int,
        pauseDelayMs: Long,
        maxPauseCycles: Int,
        maxTotalProductiveBatches: Int,
        maxTotalNetworkCalls: Int,
        seedPuuids: List<String> = emptyList(),
        async: Boolean,
        isAutoResume: Boolean,
        continuous: Boolean
    ): CohortCollectorStatusDto {
        val normalizedRegion = region.lowercase().trim()
        val cleanPatch = targetPatch?.trim()?.takeIf { it.isNotBlank() }

        if (!cohortBenchmarkService.isValidRegion(normalizedRegion)) {
            return buildInvalidParamStatus(normalizedRegion, cleanPatch, "Unsupported region '$normalizedRegion'.")
        }
        if (!cohortBenchmarkService.isValidPatchOrNull(cleanPatch)) {
            return buildInvalidParamStatus(normalizedRegion, cleanPatch, "Invalid patch format '$cleanPatch' (expected major.minor).")
        }
        if (!areValidSeedPuuids(seedPuuids)) {
            return buildInvalidParamStatus(normalizedRegion, cleanPatch, invalidSeedPuuidsMessage())
        }
        val cleanSeedPuuids = if (isAutoResume) emptyList() else cohortBenchmarkService.sanitizeSeedPuuids(seedPuuids)

        val coercedMaxBatches = maxBatches.coerceIn(1, 500)
        val coercedBatchSize = batchSize.coerceIn(1, 200)
        val coercedPauseMs = pauseDelayMs.coerceIn(0L, 60_000L)
        val coercedMaxPauseCycles = maxPauseCycles.coerceIn(1, 10_000)
        val coercedMaxSessionBatches = if (continuous) 0 else maxTotalProductiveBatches.coerceIn(1, 500)
        val coercedMaxSessionNetworkCalls = if (continuous) 0 else maxTotalNetworkCalls.coerceIn(1, 5_000)

        if (!running.compareAndSet(false, true)) {
            return getStatus(
                region = normalizedRegion,
                targetPatch = cleanPatch,
                action = "ALREADY_RUNNING_IN_PROCESS",
                customMessage = "Collector is already running in this backend JVM process; returning live status."
            )
        }

        val acquiredLock = try {
            cohortBenchmarkService.acquireCollectorProcessLock(normalizedRegion)
        } catch (e: Exception) {
            running.set(false)
            throw e
        }
        if (!acquiredLock) {
            running.set(false)
            return getStatus(
                region = normalizedRegion,
                targetPatch = cleanPatch,
                action = "LOCKED_BY_ANOTHER_INSTANCE",
                customMessage = "Collector lock is held in Redis for region '$normalizedRegion'; refusing duplicate run."
            )
        }

        val existingCheckpoint = try {
            cohortBenchmarkService.getCollectorCheckpoint(normalizedRegion, cleanPatch)
        } catch (e: Exception) {
            cohortBenchmarkService.releaseCollectorProcessLock(normalizedRegion)
            running.set(false)
            throw e
        }
        if (cleanSeedPuuids.isNotEmpty()) {
            val checkpointForSeedCap = try {
                val baseCheckpoint = existingCheckpoint
                    ?: if (cleanPatch != null) {
                        cohortBenchmarkService.getCollectorCheckpoint(normalizedRegion, null)
                    } else {
                        null
                    }
                val stalePatchAdvance = cohortBenchmarkService.isCheckpointStalePatchAdvance(
                    region = normalizedRegion,
                    existingCheckpoint = baseCheckpoint,
                    requestedPatch = cleanPatch
                )
                if (cohortBenchmarkService.wouldExceedPendingQueueCap(
                        existingCheckpoint = baseCheckpoint,
                        seedPuuids = cleanSeedPuuids,
                        checkpointStalePatchAdvance = stalePatchAdvance
                    )
                ) {
                    baseCheckpoint to true
                } else {
                    baseCheckpoint to false
                }
            } catch (e: Exception) {
                cohortBenchmarkService.releaseCollectorProcessLock(normalizedRegion)
                running.set(false)
                throw e
            }
            if (checkpointForSeedCap.second) {
                cohortBenchmarkService.releaseCollectorProcessLock(normalizedRegion)
                running.set(false)
                return buildInvalidParamStatus(
                    region = normalizedRegion,
                    targetPatch = cleanPatch ?: checkpointForSeedCap.first?.targetPatch,
                    note = "Explicit seedPuuid list would exceed pending queue cap (${CohortBenchmarkService.MAX_CHECKPOINT_PENDING_PUUIDS}); refusing before mutation.",
                    checkpoint = checkpointForSeedCap.first
                )
            }
        }

        stopRequested.set(false)
        continuousSession = continuous
        overnightSessionArmed.set(true)
        activeRegion = normalizedRegion
        activeTargetPatch = cleanPatch ?: existingCheckpoint?.targetPatch ?: activeTargetPatch
        activeBatchIndex = 0
        productiveBatchesCompleted = 0
        pauseCyclesCount = 0
        consecutivePauseCycles = 0
        maxBatchesConfigured = coercedMaxBatches
        maxPauseCyclesConfigured = coercedMaxPauseCycles
        batchSizeConfigured = coercedBatchSize
        pauseDelayMsConfigured = coercedPauseMs
        if (!isAutoResume) {
            sessionProductiveBatchesCompleted = 0
            maxSessionProductiveBatchesConfigured = coercedMaxSessionBatches
            sessionBaselineNetworkCalls = existingCheckpoint?.totalNetworkCallsMade ?: 0
            sessionNetworkCallsMade = 0
            maxSessionNetworkCallsConfigured = coercedMaxSessionNetworkCalls
            resetAndRecordSessionStartMemorySample()
        } else if (existingCheckpoint != null) {
            sessionNetworkCallsMade = (existingCheckpoint.totalNetworkCallsMade - sessionBaselineNetworkCalls).coerceAtLeast(0)
        }
        lastRunStartedAt = Instant.ofEpochMilli(timeProvider.now())

        val effectiveChunkMaxBatches = if (continuous) {
            coercedMaxBatches
        } else {
            val remainingSessionBatches = (maxSessionProductiveBatchesConfigured - sessionProductiveBatchesCompleted).coerceAtLeast(0)
            minOf(coercedMaxBatches, remainingSessionBatches)
        }

        if (async) {
            scope.launch {
                try {
                    executeResumableRun(
                        region = normalizedRegion,
                        targetPatch = cleanPatch,
                        maxBatches = effectiveChunkMaxBatches,
                        batchSize = coercedBatchSize,
                        pauseDelayMs = coercedPauseMs,
                        maxPauseCycles = coercedMaxPauseCycles,
                        seedPuuids = cleanSeedPuuids
                    )
                } catch (e: kotlinx.coroutines.CancellationException) {
                    logger.info("[OvernightCollector] Background collector run for {} cancelled (shutdown).", normalizedRegion)
                    throw e
                } catch (e: Exception) {
                    logger.error("[OvernightCollector] Error during same-process background collector run for {}", normalizedRegion, e)
                } finally {
                    lastRunCompletedAt = Instant.ofEpochMilli(timeProvider.now())
                    cohortBenchmarkService.releaseCollectorProcessLock(normalizedRegion)
                    running.set(false)
                }
            }
            return getStatus(
                region = normalizedRegion,
                targetPatch = cleanPatch,
                action = "STARTED_OR_RESUMED_IN_PROCESS",
                customMessage = "Started/resumed guarded LOW-priority collector in the same backend JVM process."
            )
        } else {
            val finalCheckpoint = try {
                runBlocking {
                    executeResumableRun(
                        region = normalizedRegion,
                        targetPatch = cleanPatch,
                        maxBatches = effectiveChunkMaxBatches,
                        batchSize = coercedBatchSize,
                        pauseDelayMs = coercedPauseMs,
                        maxPauseCycles = coercedMaxPauseCycles,
                        seedPuuids = cleanSeedPuuids
                    )
                }
            } finally {
                lastRunCompletedAt = Instant.ofEpochMilli(timeProvider.now())
                cohortBenchmarkService.releaseCollectorProcessLock(normalizedRegion)
                running.set(false)
            }
            return getStatus(
                region = normalizedRegion,
                targetPatch = cleanPatch ?: finalCheckpoint?.targetPatch,
                action = "COMPLETED_SYNCHRONOUS_RUN",
                customMessage = "Completed synchronous guarded collector run in same process (stopReason=${finalCheckpoint?.lastStopReason ?: "NONE"}, productiveBatches=$productiveBatchesCompleted/$coercedMaxBatches, sessionBatches=$sessionProductiveBatchesCompleted/$maxSessionProductiveBatchesConfigured, sessionNetworkCalls=$sessionNetworkCallsMade/$maxSessionNetworkCallsConfigured, pauseCycles=$pauseCyclesCount)."
            )
        }
    }

    /**
     * Periodic same-process auto-resume tick for armed sessions.
     * If a run paused for a long rate-limit window (`PAUSED_COOLDOWN_BUDGET_REACHED_RESUMABLE`)
     * or finished a batch chunk (`BATCH_BUDGET_REACHED_RESUMABLE`), automatically resumes from the checkpoint once
     * `readyForLowPriorityNetworkCollection` is true and memory headroom is available.
     * - Bounded sessions additionally disarm on terminal checkpoint reasons and session-level hard caps
     *   ([maxSessionProductiveBatchesConfigured], [maxSessionNetworkCallsConfigured]).
     * - Continuous sessions never disarm here; they only wait for idle / error-backoff windows to elapse.
     */
    @org.springframework.scheduling.annotation.Scheduled(
        fixedDelayString = "\${cohort.collector.auto-resume-interval-ms:30000}",
        initialDelayString = "\${cohort.collector.auto-resume-initial-delay-ms:30000}"
    )
    fun scheduledAutoResumeTick() {
        observePassivePostGcMemorySampleIfEligible()
        checkAndAutoResumeOvernightSession(async = true)
    }

    fun checkAndAutoResumeOvernightSession(async: Boolean = true): CohortCollectorStatusDto? {
        restorePersistedContinuousSessionIfDue()
        if (!overnightSessionArmed.get() || running.get() || stopRequested.get()) {
            observePassivePostGcMemorySampleIfEligible()
            return null
        }
        val region = activeRegion
        if (continuousSession) {
            val nowMs = timeProvider.now()
            if (nowMs < continuousIdleUntilMs || nowMs < continuousErrorBackoffUntilMs) {
                return null
            }
        } else if (disarmBoundedSessionIfFinished(region)) {
            return null
        }
        val liveSnap = cohortBenchmarkService.getLiveRateLimitVerification(region)
        if (!liveSnap.readyForLowPriorityNetworkCollection) {
            if (continuousSession) {
                runAutoProbeIfVerificationMissing(region, liveSnap)
            }
            return null
        }
        val memSnap = cohortBenchmarkService.getMemoryHeadroomSnapshot(allowGcHintOnPressure = true)
        if (!memSnap.hasHeadroomForLowPriority) {
            return null
        }
        logger.info(
            "[OvernightCollector] Auto-resuming armed {} session for region={} patch={} after cooldown/memory/batch window (sessionBatches={}/{}, sessionNetworkCalls={}/{}).",
            if (continuousSession) "continuous" else "bounded",
            region, activeTargetPatch ?: "auto-cached",
            sessionProductiveBatchesCompleted, maxSessionProductiveBatchesConfigured,
            sessionNetworkCallsMade, maxSessionNetworkCallsConfigured
        )
        return startOrResumeInternal(
            region = region,
            // Continuous sessions always follow the grounded current patch so a patch rollover never pins them.
            targetPatch = if (continuousSession) null else activeTargetPatch,
            maxBatches = maxBatchesConfigured,
            batchSize = batchSizeConfigured,
            pauseDelayMs = pauseDelayMsConfigured,
            maxPauseCycles = maxPauseCyclesConfigured,
            maxTotalProductiveBatches = maxSessionProductiveBatchesConfigured,
            maxTotalNetworkCalls = maxSessionNetworkCallsConfigured,
            async = async,
            isAutoResume = true,
            continuous = continuousSession
        )
    }

    /**
     * Bounded sessions only: disarms (and returns true) when the checkpoint has a terminal stop reason or a
     * session hard cap has been reached.
     */
    private fun disarmBoundedSessionIfFinished(region: String): Boolean {
        val currentCheckpoint = cohortBenchmarkService.getCollectorCheckpoint(region, activeTargetPatch)
        if (currentCheckpoint != null) {
            sessionNetworkCallsMade = (currentCheckpoint.totalNetworkCallsMade - sessionBaselineNetworkCalls).coerceAtLeast(0)
            if (currentCheckpoint.lastStopReason in TERMINAL_STOP_REASONS) {
                overnightSessionArmed.set(false)
                recordSessionEndPreGcMemorySampleIfNeeded(sessionProductiveBatchesCompleted, sessionNetworkCallsMade)
                logger.info(
                    "[OvernightCollector] Disarming auto-resume for region={} patch={}: checkpoint has terminal stopReason={}.",
                    region, activeTargetPatch ?: "auto-cached", currentCheckpoint.lastStopReason
                )
                return true
            }
        }
        if (sessionCapReached()) {
            overnightSessionArmed.set(false)
            val capReason = if (sessionNetworkCallsMade >= maxSessionNetworkCallsConfigured) {
                STOP_REASON_SESSION_NETWORK_CALL_CAP
            } else {
                STOP_REASON_SESSION_BATCH_CAP
            }
            if (currentCheckpoint != null && currentCheckpoint.lastStopReason != capReason) {
                cohortBenchmarkService.saveCollectorCheckpoint(
                    currentCheckpoint.copy(
                        sessionProductiveBatchesCompleted = sessionProductiveBatchesCompleted,
                        maxSessionProductiveBatches = maxSessionProductiveBatchesConfigured,
                        sessionNetworkCallsMade = sessionNetworkCallsMade,
                        maxSessionNetworkCalls = maxSessionNetworkCallsConfigured,
                        lastStopReason = capReason,
                        updatedAt = Instant.ofEpochMilli(timeProvider.now())
                    )
                )
            }
            recordSessionEndPreGcMemorySampleIfNeeded(sessionProductiveBatchesCompleted, sessionNetworkCallsMade)
            logger.info(
                "[OvernightCollector] Disarming auto-resume for region={} patch={}: session hard cap reached ({}, sessionBatches={}/{}, sessionNetworkCalls={}/{}).",
                region, activeTargetPatch ?: "auto-cached", capReason,
                sessionProductiveBatchesCompleted, maxSessionProductiveBatchesConfigured,
                sessionNetworkCallsMade, maxSessionNetworkCallsConfigured
            )
            return true
        }
        return false
    }

    /**
     * Signals the in-process collector to stop cleanly at the next call/batch boundary, disarms auto-resume
     * (bounded or continuous), deletes the persisted continuous session so it does not re-arm after a restart,
     * and persists checkpoint state.
     */
    fun requestStop(
        region: String = "euw1",
        targetPatch: String? = null
    ): CohortCollectorStatusDto {
        val normalizedRegion = region.lowercase().trim()
        val cleanPatch = targetPatch?.trim()?.takeIf { it.isNotBlank() }

        if (!cohortBenchmarkService.isValidRegion(normalizedRegion)) {
            return buildInvalidParamStatus(normalizedRegion, cleanPatch, "Unsupported region '$normalizedRegion'.")
        }
        if (!cohortBenchmarkService.isValidPatchOrNull(cleanPatch)) {
            return buildInvalidParamStatus(normalizedRegion, cleanPatch, "Invalid patch format '$cleanPatch' (expected major.minor).")
        }

        stopRequested.set(true)
        overnightSessionArmed.set(false)
        continuousSession = false
        persistedSessionRestoreDone.set(true)
        sessionStore.clear()
        val isCurrentlyRunning = running.get()
        if (!isCurrentlyRunning) {
            val existing = cohortBenchmarkService.getCollectorCheckpoint(normalizedRegion, cleanPatch)
            if (existing != null && existing.lastStopReason != "STOPPED_BY_OPERATOR") {
                cohortBenchmarkService.saveCollectorCheckpoint(
                    existing.copy(
                        lastStopReason = "STOPPED_BY_OPERATOR",
                        updatedAt = Instant.ofEpochMilli(timeProvider.now())
                    )
                )
            }
            recordSessionEndPreGcMemorySampleIfNeeded(sessionProductiveBatchesCompleted, sessionNetworkCallsMade)
        }

        return getStatus(
            region = normalizedRegion,
            targetPatch = cleanPatch,
            action = if (isCurrentlyRunning) "STOP_REQUESTED_IN_PROCESS" else "STOPPED",
            customMessage = if (isCurrentlyRunning) {
                "Stop requested; collector will halt at the next safe call boundary, disarm auto-resume, and checkpoint."
            } else {
                "Collector is not currently running; auto-resume disarmed and checkpoint marked STOPPED_BY_OPERATOR."
            }
        )
    }

    /**
     * Bounded, read-only status inspection from the same backend JVM process.
     * Makes zero Riot API calls and zero Redis SCANs (reads only the single checkpoint key + in-memory limiter & memory snapshots).
     */
    fun getStatus(
        region: String = "euw1",
        targetPatch: String? = null,
        action: String = "STATUS",
        customMessage: String? = null
    ): CohortCollectorStatusDto {
        val normalizedRegion = region.lowercase().trim()
        val cleanPatch = targetPatch?.trim()?.takeIf { it.isNotBlank() }

        if (!cohortBenchmarkService.isValidRegion(normalizedRegion)) {
            return buildInvalidParamStatus(normalizedRegion, cleanPatch, "Unsupported region '$normalizedRegion'.")
        }
        if (!cohortBenchmarkService.isValidPatchOrNull(cleanPatch)) {
            return buildInvalidParamStatus(normalizedRegion, cleanPatch, "Invalid patch format '$cleanPatch' (expected major.minor).")
        }

        observePassivePostGcMemorySampleIfEligible()
        val (sessionSeries, sessionDelta) = getSessionMemorySeriesAndDeltaSnapshot()
        val verification = cohortBenchmarkService.getLiveRateLimitVerification(normalizedRegion)
        val memoryHeadroom = cohortBenchmarkService.getMemoryHeadroomSnapshot(allowGcHintOnPressure = false)
        val checkpoint = cohortBenchmarkService.getCollectorCheckpoint(normalizedRegion, cleanPatch)
            ?: if (cleanPatch == null && activeTargetPatch != null) {
                cohortBenchmarkService.getCollectorCheckpoint(normalizedRegion, activeTargetPatch)
            } else {
                null
            }
        val effectivePatch = cleanPatch ?: checkpoint?.targetPatch ?: activeTargetPatch
        val isRunning = running.get() && activeRegion == normalizedRegion
        val isArmed = overnightSessionArmed.get() && activeRegion == normalizedRegion
        val isContinuous = continuousSession && activeRegion == normalizedRegion
        val nowMs = timeProvider.now()
        val waitUntilMs = maxOf(continuousIdleUntilMs, continuousErrorBackoffUntilMs)
        val nextAutoResumeNotBefore = if (isContinuous && waitUntilMs > nowMs) Instant.ofEpochMilli(waitUntilMs) else null
        val defaultMsg = when {
            isRunning -> "Collector is running in-process (productiveBatches=$productiveBatchesCompleted/$maxBatchesConfigured, sessionBatches=$sessionProductiveBatchesCompleted/$maxSessionProductiveBatchesConfigured, sessionNetworkCalls=$sessionNetworkCallsMade/$maxSessionNetworkCallsConfigured, pauseCycles=$pauseCyclesCount)."
            isArmed && isContinuous -> "Continuous collector armed and waiting (lastStopReason=${checkpoint?.lastStopReason ?: "NONE"}, nextAutoResumeNotBefore=${nextAutoResumeNotBefore ?: "next tick"}, readyForLowPriorityNetworkCollection=${verification.readyForLowPriorityNetworkCollection}, hasMemoryHeadroom=${memoryHeadroom.hasHeadroomForLowPriority}, cellsPassing=${checkpoint?.cellsPassingQualityGate ?: 0}/${checkpoint?.targetCellsCount ?: 0})."
            isArmed && checkpoint != null -> "Collector paused in-process awaiting cooldown auto-resume (lastStopReason=${checkpoint.lastStopReason}, sessionBatches=$sessionProductiveBatchesCompleted/$maxSessionProductiveBatchesConfigured, sessionNetworkCalls=$sessionNetworkCallsMade/$maxSessionNetworkCallsConfigured, cellsPassing=${checkpoint.cellsPassingQualityGate}/${checkpoint.targetCellsCount})."
            checkpoint != null -> "Collector idle in-process (lastStopReason=${checkpoint.lastStopReason}, sessionBatches=$sessionProductiveBatchesCompleted/$maxSessionProductiveBatchesConfigured, sessionNetworkCalls=$sessionNetworkCallsMade/$maxSessionNetworkCallsConfigured, cellsPassing=${checkpoint.cellsPassingQualityGate}/${checkpoint.targetCellsCount})."
            else -> "Collector idle in-process; no checkpoint recorded yet for region '$normalizedRegion'."
        }

        return CohortCollectorStatusDto(
            region = normalizedRegion,
            targetPatch = effectivePatch,
            runningInProcess = isRunning,
            overnightSessionArmed = isArmed,
            stopRequested = stopRequested.get(),
            executionMode = "SAME_PROCESS_GUARDED",
            action = action,
            message = customMessage ?: defaultMsg,
            activeBatchIndex = if (isRunning) activeBatchIndex else productiveBatchesCompleted,
            productiveBatchesCompleted = productiveBatchesCompleted,
            pauseCyclesCount = pauseCyclesCount,
            consecutivePauseCycles = consecutivePauseCycles,
            maxBatchesConfigured = maxBatchesConfigured,
            maxPauseCyclesConfigured = maxPauseCyclesConfigured,
            batchSizeConfigured = batchSizeConfigured,
            pauseDelayMsConfigured = pauseDelayMsConfigured,
            sessionProductiveBatchesCompleted = sessionProductiveBatchesCompleted,
            maxSessionProductiveBatchesConfigured = maxSessionProductiveBatchesConfigured,
            sessionNetworkCallsMade = sessionNetworkCallsMade,
            maxSessionNetworkCallsConfigured = maxSessionNetworkCallsConfigured,
            lastRunStartedAt = lastRunStartedAt,
            lastRunCompletedAt = lastRunCompletedAt,
            rateLimitVerification = verification,
            memoryHeadroom = memoryHeadroom,
            checkpoint = checkpoint,
            sessionMemorySeries = sessionSeries,
            sessionMemoryDelta = sessionDelta,
            continuousMode = isContinuous,
            nextAutoResumeNotBefore = nextAutoResumeNotBefore,
            consecutiveErrorAborts = if (isContinuous) consecutiveErrorAborts else 0,
            lastAutoProbeAt = lastAutoProbeAtMs?.let { Instant.ofEpochMilli(it) }
        )
    }

    /**
     * Guarded, bounded diagnostic probe entrypoint in the same backend JVM process.
     * - Observes real Riot `X-App-Rate-Limit`, `X-App-Rate-Limit-Count`, `X-Method-Rate-Limit`, and
     *   `X-Method-Rate-Limit-Count` headers BEFORE enabling bulk network collection.
     * - Bounded to at most 1 actual HTTP attempt (`maxRetries = 0`) per missing required endpoint (`<= 3` HTTP attempts total;
     *   `0` HTTP attempts when already verified), stopping immediately on the first `429` honoring `Retry-After`.
     */
    fun runDiagnosticProbeGuarded(
        region: String = "euw1",
        targetPatch: String? = null,
        seedPuuid: String? = null,
        seedMatchId: String? = null
    ): CohortRateLimitProbeResultDto {
        val normalizedRegion = region.lowercase().trim()
        val cleanPatch = targetPatch?.trim()?.takeIf { it.isNotBlank() }
        val nowInstant = Instant.ofEpochMilli(timeProvider.now())
        val zeroAttemptsMap = CohortBenchmarkService.REQUIRED_COLLECTOR_ENDPOINTS.associateWith { 0 }

        if (!cohortBenchmarkService.isValidRegion(normalizedRegion) || !cohortBenchmarkService.isValidPatchOrNull(cleanPatch)) {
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
                rateLimitVerification = buildInvalidParamStatus(normalizedRegion, cleanPatch, "Invalid region or patch.").rateLimitVerification,
                memoryHeadroom = cohortBenchmarkService.getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                notes = listOf("Invalid region or patch parameter; zero Redis or Riot HTTP attempts executed.")
            )
        }

        if (!probeRunning.compareAndSet(false, true)) {
            return CohortRateLimitProbeResultDto(
                region = normalizedRegion,
                probeStatus = "PROBE_ALREADY_RUNNING_IN_PROCESS",
                maxCallsPerEndpoint = 1,
                maxHttpAttemptsPerEndpoint = 1,
                maxRetriesConfigured = 0,
                totalProbeCallsMade = 0,
                totalHttpAttemptsMade = 0,
                httpAttemptsByEndpoint = zeroAttemptsMap,
                stoppedOnRateLimit429 = false,
                probedAt = nowInstant,
                rateLimitVerification = cohortBenchmarkService.getLiveRateLimitVerification(normalizedRegion),
                memoryHeadroom = cohortBenchmarkService.getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                checkpoint = cohortBenchmarkService.getCollectorCheckpoint(normalizedRegion, cleanPatch),
                notes = listOf("Diagnostic probe is already running in this JVM process; 0 duplicate HTTP attempts made.")
            )
        }

        try {
            val acquiredProbeLock = cohortBenchmarkService.acquireCollectorProbeLock(normalizedRegion)
            if (!acquiredProbeLock) {
                return CohortRateLimitProbeResultDto(
                    region = normalizedRegion,
                    probeStatus = "PROBE_COOLDOWN_LOCK_ACTIVE",
                    maxCallsPerEndpoint = 1,
                    maxHttpAttemptsPerEndpoint = 1,
                    maxRetriesConfigured = 0,
                    totalProbeCallsMade = 0,
                    totalHttpAttemptsMade = 0,
                    httpAttemptsByEndpoint = zeroAttemptsMap,
                    stoppedOnRateLimit429 = false,
                    probedAt = nowInstant,
                    rateLimitVerification = cohortBenchmarkService.getLiveRateLimitVerification(normalizedRegion),
                    memoryHeadroom = cohortBenchmarkService.getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
                    checkpoint = cohortBenchmarkService.getCollectorCheckpoint(normalizedRegion, cleanPatch),
                    notes = listOf("Diagnostic probe lock is active in Redis for '$normalizedRegion'; 0 duplicate HTTP attempts made.")
                )
            }
            return try {
                runBlocking {
                    cohortBenchmarkService.runBoundedDiagnosticRateLimitProbe(
                        region = normalizedRegion,
                        targetPatch = cleanPatch,
                        explicitSeedPuuid = seedPuuid,
                        explicitSeedMatchId = seedMatchId
                    )
                }
            } finally {
                cohortBenchmarkService.releaseCollectorProbeLock(normalizedRegion)
            }
        } finally {
            probeRunning.set(false)
        }
    }

    suspend fun executeResumableRun(
        region: String = "euw1",
        targetPatch: String? = null,
        maxBatches: Int = DEFAULT_MAX_BATCHES_PER_CHUNK,
        batchSize: Int = DEFAULT_BATCH_SIZE,
        pauseDelayMs: Long = 2_500L,
        maxPauseCycles: Int = 240,
        seedPuuids: List<String> = emptyList()
    ): CohortCollectorCheckpointDto? {
        logger.info(
            "[OvernightCollector] Starting same-process resumable LOW-priority cohort collector: region={}, patch={}, maxProductiveBatches={}, maxSessionBatches={}/{}, maxSessionNetworkCalls={}/{}, maxPauseCycles={}, batchSize={}, maxGamesPerPlayer={}",
            region, targetPatch ?: "auto-cached", maxBatches,
            sessionProductiveBatchesCompleted, maxSessionProductiveBatchesConfigured,
            sessionNetworkCallsMade, maxSessionNetworkCallsConfigured,
            maxPauseCycles, batchSize, CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER
        )

        var lastCheckpoint: CohortCollectorCheckpointDto? = null
        while (productiveBatchesCompleted < maxBatches) {
            if (stopRequested.get()) {
                overnightSessionArmed.set(false)
                val existing = lastCheckpoint ?: cohortBenchmarkService.getCollectorCheckpoint(region, targetPatch)
                if (existing != null) {
                    val stopped = existing.copy(
                        sessionProductiveBatchesCompleted = sessionProductiveBatchesCompleted,
                        maxSessionProductiveBatches = maxSessionProductiveBatchesConfigured,
                        sessionNetworkCallsMade = sessionNetworkCallsMade,
                        maxSessionNetworkCalls = maxSessionNetworkCallsConfigured,
                        lastStopReason = "STOPPED_BY_OPERATOR",
                        updatedAt = Instant.ofEpochMilli(timeProvider.now())
                    )
                    cohortBenchmarkService.saveCollectorCheckpoint(stopped)
                    lastCheckpoint = stopped
                }
                logger.info("[OvernightCollector] Stopping before productive batch {} due to operator stop request.", productiveBatchesCompleted + 1)
                break
            }

            if (sessionCapReached()) {
                overnightSessionArmed.set(false)
                val capReason = if (sessionNetworkCallsMade >= maxSessionNetworkCallsConfigured) {
                    STOP_REASON_SESSION_NETWORK_CALL_CAP
                } else {
                    STOP_REASON_SESSION_BATCH_CAP
                }
                val existing = lastCheckpoint ?: cohortBenchmarkService.getCollectorCheckpoint(region, targetPatch ?: activeTargetPatch)
                if (existing != null && existing.lastStopReason != capReason) {
                    val capped = existing.copy(
                        sessionProductiveBatchesCompleted = sessionProductiveBatchesCompleted,
                        maxSessionProductiveBatches = maxSessionProductiveBatchesConfigured,
                        sessionNetworkCallsMade = sessionNetworkCallsMade,
                        maxSessionNetworkCalls = maxSessionNetworkCallsConfigured,
                        lastStopReason = capReason,
                        updatedAt = Instant.ofEpochMilli(timeProvider.now())
                    )
                    cohortBenchmarkService.saveCollectorCheckpoint(capped)
                    lastCheckpoint = capped
                }
                logger.info(
                    "[OvernightCollector] Stopping before batch {}: session hard cap reached ({}, sessionBatches={}/{}, sessionNetworkCalls={}/{}).",
                    productiveBatchesCompleted + 1, capReason,
                    sessionProductiveBatchesCompleted, maxSessionProductiveBatchesConfigured,
                    sessionNetworkCallsMade, maxSessionNetworkCallsConfigured
                )
                break
            }

            activeBatchIndex = productiveBatchesCompleted + 1
            cohortBenchmarkService.refreshCollectorProcessLock(region)

            val processedBeforeBatch = lastCheckpoint?.processedPuuids?.size
                ?: cohortBenchmarkService.getCollectorCheckpoint(region, targetPatch ?: activeTargetPatch)?.processedPuuids?.size
                ?: 0

            val checkpoint = try {
                cohortBenchmarkService.runResumableLowPriorityCollectorBatch(
                    region = region,
                    targetPatch = if (continuousSession) null else targetPatch ?: lastCheckpoint?.targetPatch,
                    seedPuuids = if (productiveBatchesCompleted == 0) seedPuuids else emptyList(),
                    maxPlayersPerBatch = batchSize,
                    maxGamesPerPlayer = CohortBenchmarkCellDto.DEFAULT_MAX_GAMES_PER_PLAYER,
                    maxSessionNetworkCalls = if (continuousSession) null else maxSessionNetworkCallsConfigured,
                    sessionBaselineNetworkCalls = sessionBaselineNetworkCalls,
                    sessionProductiveBatchesBeforeBatch = sessionProductiveBatchesCompleted,
                    maxSessionProductiveBatches = maxSessionProductiveBatchesConfigured,
                    shouldStop = { stopRequested.get() }
                )
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                if (continuousSession) {
                    scheduleContinuousErrorBackoff()
                } else {
                    overnightSessionArmed.set(false)
                }
                val existing = lastCheckpoint ?: cohortBenchmarkService.getCollectorCheckpoint(region, targetPatch ?: activeTargetPatch)
                if (existing != null) {
                    sessionNetworkCallsMade = (existing.totalNetworkCallsMade - sessionBaselineNetworkCalls).coerceAtLeast(0)
                    val aborted = existing.copy(
                        sessionProductiveBatchesCompleted = sessionProductiveBatchesCompleted,
                        maxSessionProductiveBatches = maxSessionProductiveBatchesConfigured,
                        sessionNetworkCallsMade = sessionNetworkCallsMade,
                        maxSessionNetworkCalls = maxSessionNetworkCallsConfigured,
                        lastStopReason = STOP_REASON_SESSION_ERROR_ABORT,
                        updatedAt = Instant.ofEpochMilli(timeProvider.now())
                    )
                    cohortBenchmarkService.saveCollectorCheckpoint(aborted)
                    lastCheckpoint = aborted
                }
                recordBatchEndMemorySample(
                    batchIndex = sessionProductiveBatchesCompleted + 1,
                    totalRiotNetworkCalls = sessionNetworkCallsMade
                )
                if (continuousSession) {
                    logger.error(
                        "[OvernightCollector] Continuous session batch {} failed (consecutive={}); staying armed, retrying after {}: region={}, patch={}",
                        productiveBatchesCompleted + 1, consecutiveErrorAborts, Instant.ofEpochMilli(continuousErrorBackoffUntilMs),
                        region, targetPatch ?: activeTargetPatch ?: "auto-cached", e
                    )
                } else {
                    logger.error(
                        "[OvernightCollector] Aborting chunk and disarming auto-resume due to exception on batch {}: region={}, patch={}, error={}",
                        productiveBatchesCompleted + 1, region, targetPatch ?: activeTargetPatch ?: "auto-cached", e.message
                    )
                }
                break
            }
            lastCheckpoint = checkpoint
            sessionNetworkCallsMade = (checkpoint.totalNetworkCallsMade - sessionBaselineNetworkCalls).coerceAtLeast(0)
            if (activeTargetPatch == null && checkpoint.targetPatch != null) {
                activeTargetPatch = checkpoint.targetPatch
            }

            when (checkpoint.lastStopReason) {
                in TERMINAL_STOP_REASONS -> {
                    if (checkpoint.processedPuuids.size > processedBeforeBatch) {
                        productiveBatchesCompleted++
                        sessionProductiveBatchesCompleted++
                        consecutivePauseCycles = 0
                    }
                    recordBatchEndMemorySample(
                        batchIndex = sessionProductiveBatchesCompleted.coerceAtLeast(1),
                        totalRiotNetworkCalls = sessionNetworkCallsMade
                    )
                    if (continuousSession && checkpoint.lastStopReason != STOP_REASON_STOPPED_BY_OPERATOR) {
                        if (checkpoint.lastStopReason in CONTINUOUS_IDLE_STOP_REASONS) {
                            continuousIdleUntilMs = timeProvider.now() + CONTINUOUS_IDLE_RECHECK_MS
                        }
                        logger.info(
                            "[OvernightCollector] Continuous session waiting (stays armed): reason={}, idleRecheckAt={}, productiveBatches={}/{}, sessionBatches={}, sessionNetworkCalls={}",
                            checkpoint.lastStopReason,
                            if (continuousIdleUntilMs > timeProvider.now()) Instant.ofEpochMilli(continuousIdleUntilMs) else "next tick",
                            productiveBatchesCompleted, maxBatches,
                            sessionProductiveBatchesCompleted, sessionNetworkCallsMade
                        )
                        break
                    }
                    overnightSessionArmed.set(false)
                    logger.info(
                        "[OvernightCollector] Stopping cleanly (terminal): productiveBatches={}/{}, sessionBatches={}/{}, sessionNetworkCalls={}/{}, pauseCycles={}, reason={}",
                        productiveBatchesCompleted, maxBatches,
                        sessionProductiveBatchesCompleted, maxSessionProductiveBatchesConfigured,
                        sessionNetworkCallsMade, maxSessionNetworkCallsConfigured,
                        pauseCyclesCount, checkpoint.lastStopReason
                    )
                    break
                }
                "PAUSED_FOREGROUND_USER_REQUEST",
                "PAUSED_RETRY_AFTER_BACKOFF",
                "PAUSED_RATE_LIMIT_HEADROOM",
                "PAUSED_NETWORK_TIMEOUT",
                "PAUSED_MEMORY_HEADROOM" -> {
                    // Pause cycles do NOT consume productive batch budget (productiveBatchesCompleted is unchanged)
                    pauseCyclesCount++
                    consecutivePauseCycles++
                    logger.info(
                        "[OvernightCollector] Paused without consuming productive batch budget (productiveBatches={}/{}, sessionBatches={}/{}, consecutivePause={}/{}, totalPauses={}, reason={})",
                        productiveBatchesCompleted, maxBatches,
                        sessionProductiveBatchesCompleted, maxSessionProductiveBatchesConfigured,
                        consecutivePauseCycles, maxPauseCycles, pauseCyclesCount, checkpoint.lastStopReason
                    )
                    if (consecutivePauseCycles >= maxPauseCycles) {
                        val cooldownCheckpoint = checkpoint.copy(
                            sessionProductiveBatchesCompleted = sessionProductiveBatchesCompleted,
                            maxSessionProductiveBatches = maxSessionProductiveBatchesConfigured,
                            sessionNetworkCallsMade = sessionNetworkCallsMade,
                            maxSessionNetworkCalls = maxSessionNetworkCallsConfigured,
                            lastStopReason = "PAUSED_COOLDOWN_BUDGET_REACHED_RESUMABLE",
                            updatedAt = Instant.ofEpochMilli(timeProvider.now())
                        )
                        cohortBenchmarkService.saveCollectorCheckpoint(cooldownCheckpoint)
                        lastCheckpoint = cooldownCheckpoint
                        logger.info(
                            "[OvernightCollector] Reached maxPauseCycles={} during long rate-limit/memory/foreground window; saved PAUSED_COOLDOWN_BUDGET_REACHED_RESUMABLE (overnightSessionArmed={} for auto-resume).",
                            maxPauseCycles, overnightSessionArmed.get()
                        )
                        break
                    }
                    if (pauseDelayMs > 0L && !stopRequested.get()) {
                        val waitMs = computeEffectivePauseWaitMs(region, checkpoint.lastStopReason, pauseDelayMs)
                        delayWithStopCheckAndLockRefresh(region, waitMs)
                    }
                }
                else -> {
                    productiveBatchesCompleted++
                    sessionProductiveBatchesCompleted++
                    consecutivePauseCycles = 0
                    consecutiveErrorAborts = 0
                    recordBatchEndMemorySample(
                        batchIndex = sessionProductiveBatchesCompleted,
                        totalRiotNetworkCalls = sessionNetworkCallsMade
                    )
                    logger.info(
                        "[OvernightCollector] Completed productive batch {}/{} (sessionBatches={}/{}, sessionNetworkCalls={}/{}): region={}, patch={}, cellsPassing={}/{}, processedPuuids={}, pendingCandidates={}, networkCalls={}, stopReason={}",
                        productiveBatchesCompleted, maxBatches,
                        sessionProductiveBatchesCompleted, maxSessionProductiveBatchesConfigured,
                        sessionNetworkCallsMade, maxSessionNetworkCallsConfigured,
                        checkpoint.region, checkpoint.targetPatch ?: "NONE",
                        checkpoint.cellsPassingQualityGate, checkpoint.targetCellsCount,
                        checkpoint.processedPuuids.size, checkpoint.pendingCandidatePuuids.size,
                        checkpoint.totalNetworkCallsMade, checkpoint.lastStopReason
                    )
                    if (sessionCapReached()) {
                        overnightSessionArmed.set(false)
                        val capReason = if (sessionNetworkCallsMade >= maxSessionNetworkCallsConfigured) {
                            STOP_REASON_SESSION_NETWORK_CALL_CAP
                        } else {
                            STOP_REASON_SESSION_BATCH_CAP
                        }
                        if (checkpoint.lastStopReason != capReason) {
                            val cappedCheckpoint = checkpoint.copy(
                                sessionProductiveBatchesCompleted = sessionProductiveBatchesCompleted,
                                maxSessionProductiveBatches = maxSessionProductiveBatchesConfigured,
                                sessionNetworkCallsMade = sessionNetworkCallsMade,
                                maxSessionNetworkCalls = maxSessionNetworkCallsConfigured,
                                lastStopReason = capReason,
                                updatedAt = Instant.ofEpochMilli(timeProvider.now())
                            )
                            cohortBenchmarkService.saveCollectorCheckpoint(cappedCheckpoint)
                            lastCheckpoint = cappedCheckpoint
                        }
                        logger.info(
                            "[OvernightCollector] Disarming and stopping after productive batch {}: session hard cap reached ({}, sessionBatches={}/{}, sessionNetworkCalls={}/{}).",
                            productiveBatchesCompleted, capReason,
                            sessionProductiveBatchesCompleted, maxSessionProductiveBatchesConfigured,
                            sessionNetworkCallsMade, maxSessionNetworkCallsConfigured
                        )
                        break
                    }
                }
            }
        }
        if (!overnightSessionArmed.get()) {
            recordSessionEndPreGcMemorySampleIfNeeded(
                batchIndex = sessionProductiveBatchesCompleted,
                totalRiotNetworkCalls = sessionNetworkCallsMade
            )
        }
        return lastCheckpoint
    }

    private fun resetAndRecordSessionStartMemorySample() {
        val raw = cohortBenchmarkService.sampleRawMemoryStats()
        val nowMs = timeProvider.now()
        synchronized(sessionMemoryLock) {
            sessionBatchEndMemoryPoints.clear()
            sessionEndPreGcMemoryPoint = null
            sessionEndPostGcMemoryPoint = null
            oldGenGcCountAtSessionEndPreGc = null
            val startPt = buildSessionMemoryPoint(
                raw = raw,
                phase = MEMORY_PHASE_SESSION_START,
                batchIndex = 0,
                totalRiotNetworkCalls = 0,
                timestampEpochMs = nowMs
            )
            sessionStartMemoryPoint = startPt
            sessionPeakMemoryPoint = startPt.copy(phase = MEMORY_PHASE_SESSION_PEAK)
        }
    }

    internal fun recordBatchEndMemorySample(batchIndex: Int, totalRiotNetworkCalls: Int) {
        val raw = cohortBenchmarkService.sampleRawMemoryStats()
        val nowMs = timeProvider.now()
        synchronized(sessionMemoryLock) {
            if (sessionStartMemoryPoint == null) return
            val batchPt = buildSessionMemoryPoint(
                raw = raw,
                phase = MEMORY_PHASE_BATCH_END,
                batchIndex = batchIndex,
                totalRiotNetworkCalls = totalRiotNetworkCalls,
                timestampEpochMs = nowMs
            )
            sessionBatchEndMemoryPoints.addLast(batchPt)
            if (isHigherOrEqualPeak(batchPt, sessionPeakMemoryPoint)) {
                sessionPeakMemoryPoint = batchPt.copy(phase = MEMORY_PHASE_SESSION_PEAK)
            }
            trimBatchEndRingBufferLocked()
        }
    }

    internal fun recordSessionEndPreGcMemorySampleIfNeeded(batchIndex: Int, totalRiotNetworkCalls: Int) {
        synchronized(sessionMemoryLock) {
            if (sessionStartMemoryPoint == null || sessionEndPreGcMemoryPoint != null) return
            val raw = cohortBenchmarkService.sampleRawMemoryStats()
            val nowMs = timeProvider.now()
            val endPreGcPt = buildSessionMemoryPoint(
                raw = raw,
                phase = MEMORY_PHASE_SESSION_END_PRE_GC,
                batchIndex = batchIndex,
                totalRiotNetworkCalls = totalRiotNetworkCalls,
                timestampEpochMs = nowMs
            )
            sessionEndPreGcMemoryPoint = endPreGcPt
            oldGenGcCountAtSessionEndPreGc = raw.oldGenGcCount
            if (isHigherOrEqualPeak(endPreGcPt, sessionPeakMemoryPoint)) {
                sessionPeakMemoryPoint = endPreGcPt.copy(phase = MEMORY_PHASE_SESSION_PEAK)
            }
            trimBatchEndRingBufferLocked()
        }
    }

    internal fun observePassivePostGcMemorySampleIfEligible() {
        synchronized(sessionMemoryLock) {
            val preGcPt = sessionEndPreGcMemoryPoint ?: return
            if (sessionEndPostGcMemoryPoint != null) return
            val baselineOldGenGc = oldGenGcCountAtSessionEndPreGc ?: return
            val raw = cohortBenchmarkService.sampleRawMemoryStats()
            if (raw.oldGenGcCount > baselineOldGenGc) {
                val nowMs = timeProvider.now()
                val endPostGcPt = buildSessionMemoryPoint(
                    raw = raw,
                    phase = MEMORY_PHASE_SESSION_END_POST_GC,
                    batchIndex = preGcPt.batchIndex,
                    totalRiotNetworkCalls = preGcPt.totalRiotNetworkCalls,
                    timestampEpochMs = nowMs
                )
                sessionEndPostGcMemoryPoint = endPostGcPt
                if (isHigherOrEqualPeak(endPostGcPt, sessionPeakMemoryPoint)) {
                    sessionPeakMemoryPoint = endPostGcPt.copy(phase = MEMORY_PHASE_SESSION_PEAK)
                }
                trimBatchEndRingBufferLocked()
            }
        }
    }

    private fun trimBatchEndRingBufferLocked() {
        val reservedNonBatchPoints = (if (sessionStartMemoryPoint != null) 1 else 0) +
            (if (sessionPeakMemoryPoint != null) 1 else 0) +
            (if (sessionEndPreGcMemoryPoint != null) 1 else 0) +
            (if (sessionEndPostGcMemoryPoint != null) 1 else 0)
        val maxBatchEndPoints = (MAX_SESSION_MEMORY_POINTS - reservedNonBatchPoints).coerceAtLeast(0)
        while (sessionBatchEndMemoryPoints.size > maxBatchEndPoints) {
            sessionBatchEndMemoryPoints.removeFirst()
        }
    }

    private fun isHigherOrEqualPeak(
        candidate: CollectorSessionMemoryPointDto,
        currentPeak: CollectorSessionMemoryPointDto?
    ): Boolean {
        if (currentPeak == null) return true
        return if (candidate.cgroupCurrentMiB > 0.0 || currentPeak.cgroupCurrentMiB > 0.0) {
            if (candidate.cgroupCurrentMiB != currentPeak.cgroupCurrentMiB) {
                candidate.cgroupCurrentMiB > currentPeak.cgroupCurrentMiB
            } else {
                candidate.heapUsedMiB >= currentPeak.heapUsedMiB
            }
        } else {
            candidate.heapUsedMiB >= currentPeak.heapUsedMiB
        }
    }

    private fun getSessionMemorySeriesAndDeltaSnapshot(): Pair<List<CollectorSessionMemoryPointDto>, CollectorSessionMemoryDeltaDto?> {
        synchronized(sessionMemoryLock) {
            val startPt = sessionStartMemoryPoint ?: return emptyList<CollectorSessionMemoryPointDto>() to null
            val peakPt = sessionPeakMemoryPoint ?: startPt.copy(phase = MEMORY_PHASE_SESSION_PEAK)
            val preGcPt = sessionEndPreGcMemoryPoint
            val postGcPt = sessionEndPostGcMemoryPoint

            val series = buildList {
                add(startPt)
                addAll(sessionBatchEndMemoryPoints)
                add(peakPt)
                if (preGcPt != null) add(preGcPt)
                if (postGcPt != null) add(postGcPt)
            }.take(MAX_SESSION_MEMORY_POINTS)

            val delta = CollectorSessionMemoryDeltaDto(
                postGcCaptured = postGcPt != null,
                startAnonMiB = startPt.cgroupAnonMiB,
                peakCurrentMiB = peakPt.cgroupCurrentMiB,
                endPreGcAnonMiB = preGcPt?.cgroupAnonMiB,
                endPostGcAnonMiB = postGcPt?.cgroupAnonMiB,
                totalRetainedAnonPreGcMiB = preGcPt?.let { round2(it.cgroupAnonMiB - startPt.cgroupAnonMiB) },
                totalRetainedAnonPostGcMiB = postGcPt?.let { round2(it.cgroupAnonMiB - startPt.cgroupAnonMiB) },
                reclaimedByEndFullGcMiB = if (preGcPt != null && postGcPt != null) {
                    round2(preGcPt.heapCommittedMiB - postGcPt.heapCommittedMiB)
                } else {
                    null
                },
                deltaHeapUsedPreGcMiB = preGcPt?.let { round2(it.heapUsedMiB - startPt.heapUsedMiB) },
                deltaHeapCommittedPreGcMiB = preGcPt?.let { round2(it.heapCommittedMiB - startPt.heapCommittedMiB) },
                deltaNativeAnonResidualPreGcMiB = preGcPt?.let { round2(it.nativeAnonResidualMiB - startPt.nativeAnonResidualMiB) },
                deltaHeapUsedPostGcMiB = postGcPt?.let { round2(it.heapUsedMiB - startPt.heapUsedMiB) },
                deltaHeapCommittedPostGcMiB = postGcPt?.let { round2(it.heapCommittedMiB - startPt.heapCommittedMiB) },
                deltaMetaspaceCommittedMiB = postGcPt?.let { round2(it.metaspaceCommittedMiB - startPt.metaspaceCommittedMiB) },
                deltaNativeAnonResidualPostGcMiB = postGcPt?.let { round2(it.nativeAnonResidualMiB - startPt.nativeAnonResidualMiB) }
            )
            return series to delta
        }
    }

    private fun buildSessionMemoryPoint(
        raw: RawMemorySample,
        phase: String,
        batchIndex: Int,
        totalRiotNetworkCalls: Int,
        timestampEpochMs: Long
    ): CollectorSessionMemoryPointDto {
        val safeHeapUsed = raw.jvmHeapUsedBytes.coerceAtLeast(0L)
        val safeHeapCommitted = raw.jvmHeapCommittedBytes.coerceAtLeast(safeHeapUsed)
        val safeHeapUnusedCommitted = (safeHeapCommitted - safeHeapUsed).coerceAtLeast(0L)
        val safeMetaspaceUsed = raw.jvmMetaspaceUsedBytes.coerceAtLeast(0L)
        val safeMetaspaceCommitted = raw.jvmMetaspaceCommittedBytes.coerceAtLeast(safeMetaspaceUsed)
        val safeDirectUsed = raw.directBufferUsedBytes.coerceAtLeast(0L)
        val safeCgroupCurrent = raw.cgroupMemoryCurrentBytes?.coerceAtLeast(0L) ?: 0L
        val safeCgroupPeak = raw.cgroupMemoryPeakBytes?.takeIf { it > 0L }
        val safeCgroupAnon = raw.cgroupAnonBytes?.coerceAtLeast(0L) ?: 0L
        val safeCgroupFile = raw.cgroupFileCacheBytes?.coerceAtLeast(0L) ?: 0L

        val cgroupCurrentMiB = bytesToMiB(safeCgroupCurrent)
        val cgroupPeakMiB = safeCgroupPeak?.let { bytesToMiB(it) }
        val cgroupAnonMiB = bytesToMiB(safeCgroupAnon)
        val cgroupFileCacheMiB = bytesToMiB(safeCgroupFile)
        val heapUsedMiB = bytesToMiB(safeHeapUsed)
        val heapCommittedMiB = bytesToMiB(safeHeapCommitted)
        val heapUnusedCommittedMiB = bytesToMiB(safeHeapUnusedCommitted)
        val metaspaceUsedMiB = bytesToMiB(safeMetaspaceUsed)
        val metaspaceCommittedMiB = bytesToMiB(safeMetaspaceCommitted)
        val directBuffersUsedMiB = bytesToMiB(safeDirectUsed)

        val nativeResidualMiB = if (safeCgroupCurrent > 0L) {
            round2((cgroupCurrentMiB - heapCommittedMiB - metaspaceCommittedMiB - directBuffersUsedMiB).coerceAtLeast(0.0))
        } else {
            0.0
        }
        val nativeAnonResidualMiB = if (safeCgroupAnon > 0L) {
            round2((cgroupAnonMiB - heapCommittedMiB - metaspaceCommittedMiB - directBuffersUsedMiB).coerceAtLeast(0.0))
        } else {
            0.0
        }

        return CollectorSessionMemoryPointDto(
            phase = phase,
            batchIndex = batchIndex,
            totalRiotNetworkCalls = totalRiotNetworkCalls,
            timestampEpochMs = timestampEpochMs,
            cgroupCurrentMiB = cgroupCurrentMiB,
            cgroupPeakMiB = cgroupPeakMiB,
            cgroupAnonMiB = cgroupAnonMiB,
            cgroupFileCacheMiB = cgroupFileCacheMiB,
            heapUsedMiB = heapUsedMiB,
            heapCommittedMiB = heapCommittedMiB,
            heapUnusedCommittedMiB = heapUnusedCommittedMiB,
            metaspaceUsedMiB = metaspaceUsedMiB,
            metaspaceCommittedMiB = metaspaceCommittedMiB,
            directBuffersUsedMiB = directBuffersUsedMiB,
            nativeResidualMiB = nativeResidualMiB,
            nativeAnonResidualMiB = nativeAnonResidualMiB
        )
    }

    private fun bytesToMiB(bytes: Long): Double = round2(bytes.toDouble() / BYTES_PER_MIB)

    private fun round2(value: Double): Double = (value * 100.0).roundToLong() / 100.0

    private fun computeEffectivePauseWaitMs(
        region: String,
        stopReason: String,
        pauseDelayMs: Long
    ): Long {
        if (pauseDelayMs <= 0L) return 0L
        if (stopReason == "PAUSED_RETRY_AFTER_BACKOFF") {
            val snap = cohortBenchmarkService.getLiveRateLimitVerification(region)
            val retryUntilMs = snap.retryAfterUntil?.toEpochMilli() ?: 0L
            val remainingMs = (retryUntilMs - timeProvider.now() + 50L).coerceAtLeast(0L)
            val maxSingleCycleWaitMs = (pauseDelayMs * 24L).coerceAtMost(60_000L)
            return maxOf(pauseDelayMs, remainingMs.coerceAtMost(maxSingleCycleWaitMs))
        }
        return pauseDelayMs
    }

    private suspend fun delayWithStopCheckAndLockRefresh(region: String, totalWaitMs: Long) {
        var remaining = totalWaitMs
        val sliceMs = 2_500L
        while (remaining > 0L && !stopRequested.get()) {
            val step = minOf(remaining, sliceMs)
            delay(step)
            remaining -= step
            if (remaining > 0L && !stopRequested.get()) {
                cohortBenchmarkService.refreshCollectorProcessLock(region)
            }
        }
    }

    private fun buildInvalidParamStatus(
        region: String,
        targetPatch: String?,
        note: String,
        checkpoint: CohortCollectorCheckpointDto? = null
    ): CohortCollectorStatusDto {
        return CohortCollectorStatusDto(
            region = region,
            targetPatch = targetPatch,
            runningInProcess = false,
            overnightSessionArmed = false,
            stopRequested = false,
            executionMode = "SAME_PROCESS_GUARDED",
            action = "INVALID_PARAMETERS",
            message = note,
            rateLimitVerification = RateLimitVerificationSnapshotDto(
                region = region,
                appLimitsVerifiedFromHeaders = false,
                appRateLimitHeader = null,
                appRateLimitCountHeader = null,
                activeAppBuckets = emptyList(),
                appHasHeadroomForLowPriority = false,
                methodLimitsByEndpoint = emptyMap(),
                verifiedMethodEndpoints = emptySet(),
                missingRequiredMethodEndpoints = CohortBenchmarkService.REQUIRED_COLLECTOR_ENDPOINTS,
                lastRateLimitType = null,
                serviceRateLimitActive = false,
                foregroundYieldActive = false,
                lowPriorityCapRatio = 0.70,
                userRequestYieldWindowMs = 2_000L,
                activeUserRequests = 0,
                lastHighPriorityRequestAt = null,
                retryAfterUntil = null,
                networkCollectionEnabled = false,
                readyForLowPriorityNetworkCollection = false
            ),
            memoryHeadroom = cohortBenchmarkService.getMemoryHeadroomSnapshot(allowGcHintOnPressure = false),
            checkpoint = checkpoint
        )
    }
}

