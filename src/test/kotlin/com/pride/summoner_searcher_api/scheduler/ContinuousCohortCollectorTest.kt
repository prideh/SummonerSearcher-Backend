package com.pride.summoner_searcher_api.scheduler

import com.pride.summoner_searcher_api.controller.CohortCollectorAdminController
import com.pride.summoner_searcher_api.dto.CohortCollectorCheckpointDto
import com.pride.summoner_searcher_api.dto.CohortRateLimitProbeResultDto
import com.pride.summoner_searcher_api.dto.MemoryHeadroomSnapshotDto
import com.pride.summoner_searcher_api.dto.RateLimitVerificationSnapshotDto
import com.pride.summoner_searcher_api.model.User
import com.pride.summoner_searcher_api.service.CohortBenchmarkService
import com.pride.summoner_searcher_api.service.RawMemorySample
import com.pride.summoner_searcher_api.service.TimeProvider
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.BehaviorSpec
import io.kotest.matchers.collections.shouldContainExactly
import io.kotest.matchers.shouldBe
import io.kotest.matchers.shouldNotBe
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.every
import io.mockk.mockk
import org.springframework.http.HttpStatus
import org.springframework.security.core.authority.SimpleGrantedAuthority
import org.springframework.web.server.ResponseStatusException
import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

/**
 * Behaviour of the admin-armed continuous (24/7) collector session in [OvernightCohortCollectorRunner]
 * and the ADMIN gate of [CohortCollectorAdminController]. The service is mocked; the rate-limit and memory
 * guards are represented by the readiness / headroom snapshots the runner consults before every chunk.
 */
class ContinuousCohortCollectorTest : BehaviorSpec({

    val startEpochMs = Instant.parse("2026-12-21T08:00:00Z").toEpochMilli()

    /** Wires a runner against a mocked [CohortBenchmarkService] whose batch outcomes are scripted. */
    class Harness(
        initialStore: ContinuousCollectorSessionConfig? = null,
        rearmDelayMs: Long = OvernightCohortCollectorRunner.DEFAULT_REARM_DELAY_MS
    ) {
        val clockMs = AtomicLong(startEpochMs)
        val clock = object : TimeProvider {
            override fun now(): Long = clockMs.get()
        }
        val store = InMemoryCohortCollectorSessionStore(initialStore)
        val service = mockk<CohortBenchmarkService>(relaxed = true)

        /** Scripted outcome per batch call: a stop reason, or null to throw. */
        val outcomes = ArrayDeque<String?>()  // kotlin.collections.ArrayDeque (allows null = throw)
        var batchCalls = 0
        var lastCheckpoint: CohortCollectorCheckpointDto? = null
        val targetPatchesSeen = mutableListOf<String?>()
        val sessionNetworkCapsSeen = mutableListOf<Int?>()
        var ready = true
        var networkEnabled = true
        var missingEndpoints: Set<String> = emptySet()
        var memoryHeadroom = true
        var lockAvailable = true
        var probeCalls = 0

        init {
            every { service.isValidRegion(any()) } answers { firstArg<String>() == "euw1" }
            every { service.isValidPatchOrNull(any()) } returns true
            every { service.isValidCandidatePuuid(any()) } returns true
            every { service.sanitizeSeedPuuids(any()) } answers { firstArg() }
            every { service.acquireCollectorProcessLock(any()) } answers { lockAvailable }
            every { service.getCollectorCheckpoint(any(), any()) } answers { lastCheckpoint }
            every { service.saveCollectorCheckpoint(any()) } answers { lastCheckpoint = firstArg() }
            every { service.sampleRawMemoryStats() } returns RawMemorySample(
                jvmHeapUsedBytes = 100L * 1024 * 1024,
                jvmHeapCommittedBytes = 200L * 1024 * 1024,
                jvmHeapMaxBytes = 400L * 1024 * 1024
            )
            every { service.getLiveRateLimitVerification(any()) } answers { snapshot() }
            every { service.getMemoryHeadroomSnapshot(any()) } answers { memorySnapshot() }
            every { service.acquireCollectorProbeLock(any(), any()) } returns true
            coEvery { service.runBoundedDiagnosticRateLimitProbe(any(), any(), any(), any()) } answers {
                probeCalls++
                CohortRateLimitProbeResultDto(
                    region = "euw1",
                    probeStatus = "PROBED",
                    probedAt = Instant.ofEpochMilli(clockMs.get()),
                    rateLimitVerification = snapshot()
                )
            }
            coEvery {
                service.runResumableLowPriorityCollectorBatch(any(), any(), any(), any(), any(), any(), any(), any(), any(), any())
            } answers {
                batchCalls++
                targetPatchesSeen.add(secondArg())
                sessionNetworkCapsSeen.add(arg(5))
                val reason = if (outcomes.isEmpty()) "BATCH_BUDGET_REACHED_RESUMABLE" else outcomes.removeFirst()
                    ?: throw IllegalStateException("simulated batch failure")
                val previous = lastCheckpoint
                val next = CohortCollectorCheckpointDto(
                    region = "euw1",
                    targetPatch = "16.24",
                    patchSelectionSource = "GROUNDED_CURRENT_PATCH_STORE",
                    processedPuuids = (previous?.processedPuuids ?: emptySet()) + "puuid-$batchCalls",
                    totalNetworkCallsMade = (previous?.totalNetworkCallsMade ?: 0) + 25,
                    lastStopReason = reason,
                    startedAt = Instant.ofEpochMilli(startEpochMs),
                    updatedAt = Instant.ofEpochMilli(clockMs.get())
                )
                lastCheckpoint = next
                next
            }
        }

        val runner = OvernightCohortCollectorRunner(
            cohortBenchmarkService = service,
            sessionStore = store,
            timeProvider = clock,
            rearmDelayMs = rearmDelayMs
        )

        fun advance(ms: Long) {
            clockMs.addAndGet(ms)
        }

        fun tick(): Boolean = runner.checkAndAutoResumeOvernightSession(async = false) != null

        fun snapshot() = RateLimitVerificationSnapshotDto(
            region = "euw1",
            appLimitsVerifiedFromHeaders = missingEndpoints.isEmpty(),
            appRateLimitHeader = null,
            appRateLimitCountHeader = null,
            activeAppBuckets = emptyList(),
            appHasHeadroomForLowPriority = true,
            methodLimitsByEndpoint = emptyMap(),
            missingRequiredMethodEndpoints = missingEndpoints,
            lowPriorityCapRatio = 0.5,
            userRequestYieldWindowMs = 2_000L,
            activeUserRequests = 0,
            lastHighPriorityRequestAt = null,
            retryAfterUntil = null,
            networkCollectionEnabled = networkEnabled,
            readyForLowPriorityNetworkCollection = ready
        )

        fun memorySnapshot() = MemoryHeadroomSnapshotDto(
            measuredAt = Instant.ofEpochMilli(clockMs.get()),
            memoryMeasurementSource = "TEST",
            jvmHeapUsedBytes = 100L,
            jvmHeapCommittedBytes = 200L,
            jvmHeapMaxBytes = 400L,
            effectiveMemoryUsedBytes = 100L,
            effectiveMemoryLimitBytes = 400L,
            jvmHeapUtilizationRatio = 0.25,
            containerUtilizationRatio = 0.25,
            effectiveUtilizationRatio = 0.25,
            estimatedFreeHeadroomBytes = 300L,
            hasHeadroomForLowPriority = memoryHeadroom
        )
    }

    Given("an admin-armed continuous session") {

        When("chunks keep completing past the former session batch / network-call caps") {
            val h = Harness()
            h.runner.startContinuous(region = "euw1", maxBatchesPerChunk = 2, armedBy = "admin@example.com", async = false)
            repeat(5) { h.tick() }
            val status = h.runner.getStatus("euw1")

            Then("it never stops at a cap, stays armed, follows the grounded patch and passes no session network cap") {
                // 6 chunks x 2 productive batches = 12 batches, 300 network calls (former defaults: 4 batches / 60 calls)
                h.batchCalls shouldBe 12
                h.lastCheckpoint!!.totalNetworkCallsMade shouldBe 300
                h.lastCheckpoint!!.lastStopReason shouldBe "BATCH_BUDGET_REACHED_RESUMABLE"
                status.overnightSessionArmed shouldBe true
                status.continuousMode shouldBe true
                h.targetPatchesSeen.toSet() shouldBe setOf<String?>(null)
                h.sessionNetworkCapsSeen.toSet() shouldBe setOf<Int?>(null)
                h.store.stored!!.armedBy shouldBe "admin@example.com"
                h.store.stored!!.maxBatchesPerChunk shouldBe 2
            }
        }

        When("there is nothing to collect (NO_CANDIDATES_REMAINING / ALL_TARGET_CELLS_SATISFIED)") {
            val h = Harness()
            h.outcomes.add("NO_CANDIDATES_REMAINING")
            h.runner.startContinuous(region = "euw1", async = false)
            val armedAfterIdle = h.runner.getStatus("euw1")
            h.advance(OvernightCohortCollectorRunner.CONTINUOUS_IDLE_RECHECK_MS - 1)
            val resumedTooEarly = h.tick()
            h.advance(1)
            h.outcomes.add("ALL_TARGET_CELLS_SATISFIED")
            val resumedAfterIdle = h.tick()
            val armedAfterSatisfied = h.runner.getStatus("euw1")

            Then("it stays armed and re-checks only after the 10 minute idle window") {
                armedAfterIdle.overnightSessionArmed shouldBe true
                armedAfterIdle.nextAutoResumeNotBefore shouldBe
                    Instant.ofEpochMilli(startEpochMs + OvernightCohortCollectorRunner.CONTINUOUS_IDLE_RECHECK_MS)
                resumedTooEarly shouldBe false
                resumedAfterIdle shouldBe true
                h.batchCalls shouldBe 2
                armedAfterSatisfied.overnightSessionArmed shouldBe true
                armedAfterSatisfied.nextAutoResumeNotBefore shouldNotBe null
            }
        }

        When("batches keep throwing") {
            val h = Harness()
            h.lastCheckpoint = CohortCollectorCheckpointDto(
                region = "euw1",
                targetPatch = "16.24",
                patchSelectionSource = "GROUNDED_CURRENT_PATCH_STORE",
                lastStopReason = "BATCH_BUDGET_REACHED_RESUMABLE",
                startedAt = Instant.ofEpochMilli(startEpochMs),
                updatedAt = Instant.ofEpochMilli(startEpochMs)
            )
            repeat(8) { h.outcomes.add(null) }
            h.runner.startContinuous(region = "euw1", async = false)
            val backoffs = mutableListOf<Long>()
            var previousNow = h.clockMs.get()
            repeat(7) {
                val status = h.runner.getStatus("euw1")
                val waitMs = status.nextAutoResumeNotBefore!!.toEpochMilli() - previousNow
                backoffs.add(waitMs)
                h.advance(waitMs - 1)
                h.tick() shouldBe false
                h.advance(1)
                previousNow = h.clockMs.get()
                h.tick() shouldBe true
            }
            val finalStatus = h.runner.getStatus("euw1")
            h.outcomes.clear()
            h.advance(OvernightCohortCollectorRunner.CONTINUOUS_ERROR_BACKOFF_MAX_MS)
            h.tick()
            val recoveredStatus = h.runner.getStatus("euw1")

            Then("it stays armed with exponential backoff from 30 s capped at 15 min, and resets after a productive batch") {
                backoffs shouldContainExactly listOf(30_000L, 60_000L, 120_000L, 240_000L, 480_000L, 900_000L, 900_000L)
                finalStatus.overnightSessionArmed shouldBe true
                finalStatus.consecutiveErrorAborts shouldBe 8
                finalStatus.checkpoint?.lastStopReason shouldBe OvernightCohortCollectorRunner.STOP_REASON_SESSION_ERROR_ABORT
                recoveredStatus.consecutiveErrorAborts shouldBe 0
                recoveredStatus.overnightSessionArmed shouldBe true
            }
        }

        When("live rate-limit verification is missing after a restart") {
            val h = Harness()
            h.ready = false
            h.missingEndpoints = setOf("match-v5-match-by-id")
            h.outcomes.add(OvernightCohortCollectorRunner.STOP_REASON_RATE_LIMIT_NOT_READY)
            h.runner.startContinuous(region = "euw1", async = false)
            val armedAfterNotReady = h.runner.getStatus("euw1")
            val firstTick = h.tick()
            val probesAfterFirstTick = h.probeCalls
            h.advance(60_000L)
            h.tick()
            val probesAfterOneMinute = h.probeCalls
            h.advance(OvernightCohortCollectorRunner.CONTINUOUS_AUTO_PROBE_INTERVAL_MS)
            h.tick()
            val probesAfterInterval = h.probeCalls
            h.networkEnabled = false
            h.advance(OvernightCohortCollectorRunner.CONTINUOUS_AUTO_PROBE_INTERVAL_MS)
            h.tick()
            val probesWithNetworkDisabled = h.probeCalls

            Then("it waits armed without resuming and auto-probes at most once per 10 minutes") {
                armedAfterNotReady.overnightSessionArmed shouldBe true
                armedAfterNotReady.nextAutoResumeNotBefore shouldBe null
                firstTick shouldBe false
                h.batchCalls shouldBe 1
                probesAfterFirstTick shouldBe 1
                probesAfterOneMinute shouldBe 1
                probesAfterInterval shouldBe 2
                probesWithNetworkDisabled shouldBe 2
            }
        }

        When("the memory guard reports no headroom") {
            val h = Harness()
            h.runner.startContinuous(region = "euw1", async = false)
            h.memoryHeadroom = false
            val resumedWithoutHeadroom = h.tick()
            h.memoryHeadroom = true
            val resumedWithHeadroom = h.tick()

            Then("auto-resume waits for headroom") {
                resumedWithoutHeadroom shouldBe false
                resumedWithHeadroom shouldBe true
            }
        }

        When("the Redis collector lock is still held by the previous container") {
            val h = Harness()
            h.lockAvailable = false
            val lockedStatus = h.runner.startContinuous(region = "euw1", maxBatchesPerChunk = 1, async = false)
            h.lockAvailable = true
            val resumed = h.tick()

            Then("the session stays armed and starts once the lock frees") {
                lockedStatus.action shouldBe "LOCKED_BY_ANOTHER_INSTANCE"
                lockedStatus.overnightSessionArmed shouldBe true
                resumed shouldBe true
                h.batchCalls shouldBe 1
            }
        }

        When("the operator stops it") {
            val h = Harness()
            h.runner.startContinuous(region = "euw1", maxBatchesPerChunk = 1, async = false)
            val stopStatus = h.runner.requestStop(region = "euw1")
            h.advance(OvernightCohortCollectorRunner.CONTINUOUS_IDLE_RECHECK_MS)
            val resumedAfterStop = h.tick()

            Then("it disarms, clears the persisted session and never auto-resumes") {
                stopStatus.overnightSessionArmed shouldBe false
                stopStatus.continuousMode shouldBe false
                stopStatus.checkpoint?.lastStopReason shouldBe OvernightCohortCollectorRunner.STOP_REASON_STOPPED_BY_OPERATOR
                h.store.stored shouldBe null
                resumedAfterStop shouldBe false
                h.batchCalls shouldBe 1
            }
        }

        When("an unsupported region is requested") {
            val h = Harness()
            val status = h.runner.startContinuous(region = "mars1", async = false)

            Then("nothing is persisted or armed") {
                status.action shouldBe "INVALID_PARAMETERS"
                h.store.saveCount shouldBe 0
                h.runner.getStatus("euw1").overnightSessionArmed shouldBe false
            }
        }
    }

    Given("a persisted continuous session and a freshly booted backend") {
        val persisted = ContinuousCollectorSessionConfig(
            region = "euw1",
            maxBatchesPerChunk = 3,
            batchSize = 4,
            pauseDelayMs = 1_000L,
            maxPauseCycles = 10,
            armedAt = Instant.ofEpochMilli(startEpochMs - 86_400_000L),
            armedBy = "admin@example.com"
        )

        When("ticks run before and after the re-arm delay") {
            val h = Harness(initialStore = persisted)
            h.advance(OvernightCohortCollectorRunner.DEFAULT_REARM_DELAY_MS - 1)
            val resumedDuringDeployWindow = h.tick()
            val armedDuringDeployWindow = h.runner.getStatus("euw1").overnightSessionArmed
            h.advance(1)
            val resumedAfterDelay = h.tick()
            val statusAfterDelay = h.runner.getStatus("euw1")
            h.runner.shutdown()

            Then("it re-arms only after the delay with the persisted parameters, and shutdown keeps the session persisted") {
                resumedDuringDeployWindow shouldBe false
                armedDuringDeployWindow shouldBe false
                resumedAfterDelay shouldBe true
                h.batchCalls shouldBe 3
                statusAfterDelay.overnightSessionArmed shouldBe true
                statusAfterDelay.continuousMode shouldBe true
                statusAfterDelay.batchSizeConfigured shouldBe 4
                h.store.stored shouldBe persisted
            }
        }

        When("an operator stops it during the re-arm delay") {
            val h = Harness(initialStore = persisted)
            h.runner.requestStop(region = "euw1")
            h.advance(OvernightCohortCollectorRunner.DEFAULT_REARM_DELAY_MS)
            val resumed = h.tick()

            Then("it is never restored") {
                resumed shouldBe false
                h.store.stored shouldBe null
                h.batchCalls shouldBe 0
            }
        }
    }

    Given("the admin collector controller") {
        val h = Harness()
        val controller = CohortCollectorAdminController(runner = h.runner, cohortBenchmarkService = h.service)
        val admin = User(email = "admin@example.com", hashedPassword = "hash", role = "ADMIN")
        val regular = User(email = "user@example.com", hashedPassword = "hash", role = "USER")

        When("a non-admin or anonymous caller uses it") {
            val forbiddenStart = shouldThrow<ResponseStatusException> { controller.start(user = regular, region = "euw1") }
            val forbiddenStop = shouldThrow<ResponseStatusException> { controller.stop(user = regular, region = "euw1") }
            val forbiddenStatus = shouldThrow<ResponseStatusException> { controller.getStatus(user = regular, region = "euw1") }
            val anonymous = shouldThrow<ResponseStatusException> { controller.getStatus(user = null, region = "euw1") }

            Then("it is rejected without arming anything") {
                forbiddenStart.statusCode shouldBe HttpStatus.FORBIDDEN
                forbiddenStop.statusCode shouldBe HttpStatus.FORBIDDEN
                forbiddenStatus.statusCode shouldBe HttpStatus.FORBIDDEN
                anonymous.statusCode shouldBe HttpStatus.UNAUTHORIZED
                h.store.saveCount shouldBe 0
                h.store.clearCount shouldBe 0
            }
        }

        When("an admin starts and stops it") {
            val started = controller.start(user = admin, region = "euw1", maxBatches = 1, batchSize = 2)
            // start() launches the chunk asynchronously; wait for its first batch before stopping.
            coVerify(timeout = 5_000) {
                h.service.runResumableLowPriorityCollectorBatch(any(), null, any(), 2, any(), null, any(), any(), any(), any())
            }
            val stopped = controller.stop(user = admin, region = "euw1")

            Then("the session is armed as continuous, persisted with the admin's email, and then cleared") {
                started.statusCode shouldBe HttpStatus.OK
                started.body!!.continuousMode shouldBe true
                h.store.saveCount shouldBe 1
                stopped.body!!.overnightSessionArmed shouldBe false
                h.store.stored shouldBe null
            }
        }
    }

    Given("users with persisted roles") {
        When("their Spring Security authorities are read") {
            Then("the role column is exposed as a Spring Security authority for hasRole checks") {
            User(email = "a@example.com", hashedPassword = "h", role = "ADMIN").authorities.toList() shouldBe
                listOf(SimpleGrantedAuthority("ROLE_ADMIN"))
            User(email = "b@example.com", hashedPassword = "h", role = " admin ").authorities.toList() shouldBe
                listOf(SimpleGrantedAuthority("ROLE_ADMIN"))
            User(email = "c@example.com", hashedPassword = "h").authorities.toList() shouldBe
                listOf(SimpleGrantedAuthority("ROLE_USER"))
            }
        }
    }
})
