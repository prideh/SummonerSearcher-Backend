package com.pride.summoner_searcher_api.service

import com.fasterxml.jackson.databind.ObjectMapper
import com.pride.summoner_searcher_api.exception.ColdProfileLoadRateLimitedException
import com.pride.summoner_searcher_api.exception.ProfileRefreshCapacityException
import com.pride.summoner_searcher_api.repository.IndexedPlayerRepository
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.every
import io.mockk.mockk
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.data.redis.core.ValueOperations
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/**
 * Global refresh budget and memory admission in [PlayerCacheService]: background refreshes are shed (never queued),
 * user-triggered refreshes queue on their own bounded budget and fail with 503-mapped exceptions.
 */
class PlayerCacheRefreshBudgetTest {

    private val objectMapper = ObjectMapper().findAndRegisterModules()

    private class SettableMemory(@Volatile var oldGenRatio: Double = 0.10) : MemoryStatsProvider {
        override fun sample(): RawMemorySample {
            val max = 1_000_000_000L
            val used = (oldGenRatio * max).toLong()
            return RawMemorySample(
                jvmHeapUsedBytes = used,
                jvmHeapCommittedBytes = max,
                jvmHeapMaxBytes = max,
                oldGenUsedBytes = used,
                oldGenMaxBytes = max,
                oldGenUsedAfterLastGcBytes = used
            )
        }
    }

    private class Harness(
        val service: PlayerCacheService,
        val riotApiService: RiotApiService,
        val memory: SettableMemory,
        val redisMap: ConcurrentHashMap<String, String>,
        val gate: CompletableDeferred<Unit>,
        val inFlightSummonerCalls: AtomicInteger,
        val peakSummonerCalls: AtomicInteger
    )

    private fun harness(
        maxBackground: Int = 2,
        maxUser: Int = 3,
        maxQueuedUser: Int = 12,
        userQueueWaitMs: Long = 20_000L
    ): Harness {
        val redisMap = ConcurrentHashMap<String, String>()
        val valueOps = mockk<ValueOperations<String, String>>(relaxed = true)
        every { valueOps.set(any(), any(), any<Duration>()) } answers { redisMap[firstArg()] = secondArg() }
        every { valueOps.setIfAbsent(any(), any(), any<Duration>()) } answers { redisMap.putIfAbsent(firstArg(), secondArg()) == null }
        every { valueOps.get(any()) } answers { redisMap[firstArg()] }
        val stringRedisTemplate = mockk<StringRedisTemplate>(relaxed = true)
        every { stringRedisTemplate.opsForValue() } returns valueOps
        every { stringRedisTemplate.delete(any<String>()) } answers { redisMap.remove(firstArg()) != null }
        val redisCacheService = RedisCacheService(stringRedisTemplate, objectMapper)

        val gate = CompletableDeferred<Unit>()
        val inFlight = AtomicInteger(0)
        val peak = AtomicInteger(0)
        val riotApiService = mockk<RiotApiService>(relaxed = true)
        coEvery { riotApiService.getSummonerByPuuid(any(), any()) } coAnswers {
            val now = inFlight.incrementAndGet()
            peak.accumulateAndGet(now) { a, b -> maxOf(a, b) }
            try {
                gate.await()
            } finally {
                inFlight.decrementAndGet()
            }
            null
        }
        val memory = SettableMemory()
        val service = PlayerCacheService(
            redisCacheService = redisCacheService,
            riotApiService = riotApiService,
            indexedPlayerRepository = mockk<IndexedPlayerRepository>(relaxed = true),
            objectMapper = objectMapper,
            memoryStatsProvider = memory,
            refreshMemoryGuard = RefreshMemoryGuard(memoryStatsProvider = memory, gcRequester = {}),
            maxConcurrentBackgroundRefreshes = maxBackground,
            maxConcurrentUserRefreshes = maxUser,
            maxQueuedUserRefreshes = maxQueuedUser,
            userRefreshQueueWaitMs = userQueueWaitMs
        )
        return Harness(service, riotApiService, memory, redisMap, gate, inFlight, peak)
    }

    private suspend fun awaitCondition(description: String, condition: () -> Boolean) {
        withTimeout(5_000L) {
            while (!condition()) delay(10L)
        }
        assertTrue(condition(), description)
    }

    @Test
    fun `background refresh is shed under memory pressure and keeps its cooldown`() = runBlocking {
        val h = harness()
        h.memory.oldGenRatio = 0.80 // ELEVATED

        val launched = h.service.triggerBackgroundRefreshIfCooldownAllows("puuid-bg", "euw1", "Bg", "EUW")

        assertFalse(launched)
        assertTrue(h.redisMap.keys.any { it.startsWith("cooldown:profile:refresh:") }, "cooldown must be kept for shed refreshes")
        assertEquals(1L, h.service.getRefreshBudgetTelemetry()["backgroundRefreshesSkippedForMemory"])
        delay(100L)
        coVerify(exactly = 0) { h.riotApiService.getSummonerByPuuid(any(), any()) }

        // The kept cooldown means an immediate retry is not even evaluated.
        h.memory.oldGenRatio = 0.10
        assertFalse(h.service.triggerBackgroundRefreshIfCooldownAllows("puuid-bg", "euw1", "Bg", "EUW"))
    }

    @Test
    fun `at most max-concurrent-background refreshes run, the rest are shed instead of queued`() = runBlocking {
        val h = harness(maxBackground = 2)

        (1..5).forEach { i -> h.service.triggerBackgroundRefreshIfCooldownAllows("puuid-$i", "euw1", "P$i", "EUW") }
        awaitCondition("two background refreshes must start") { h.inFlightSummonerCalls.get() == 2 }
        delay(150L)

        assertEquals(2, h.peakSummonerCalls.get())
        val telemetry = h.service.getRefreshBudgetTelemetry()
        assertEquals(3L, telemetry["backgroundRefreshesSkippedForBudget"])
        assertEquals(0L, telemetry["backgroundRefreshPermitsAvailable"])

        h.gate.complete(Unit)
        awaitCondition("permits must be released after the refreshes finish") {
            h.service.getRefreshBudgetTelemetry()["backgroundRefreshPermitsAvailable"] == 2L
        }
    }

    @Test
    fun `cold load is rejected with MEMORY_CRITICAL before any Riot call`() = runBlocking {
        val h = harness()
        h.memory.oldGenRatio = 0.95

        val ex = assertThrows<ProfileRefreshCapacityException> {
            runBlocking { h.service.getPlayerProfile("puuid-cold", "euw1", "Cold", "EUW") }
        }

        assertEquals(ProfileRefreshCapacityException.Reason.MEMORY_CRITICAL, ex.reason)
        coVerify(exactly = 0) { h.riotApiService.getSummonerByPuuid(any(), any()) }
    }

    @Test
    fun `cold load is rejected with QUEUE_FULL when all user permits are busy and the queue is full`() = runBlocking {
        val h = harness(maxUser = 1, maxQueuedUser = 0)
        val first = async { h.service.getPlayerProfile("puuid-1", "euw1", "One", "EUW") }
        awaitCondition("first cold load must hold the only user permit") { h.inFlightSummonerCalls.get() == 1 }

        val ex = assertThrows<ProfileRefreshCapacityException> {
            runBlocking { h.service.getPlayerProfile("puuid-2", "euw1", "Two", "EUW") }
        }
        assertEquals(ProfileRefreshCapacityException.Reason.QUEUE_FULL, ex.reason)

        h.gate.complete(Unit)
        first.await()
        awaitCondition("the user permit must be released after the refresh finishes") {
            h.service.getRefreshBudgetTelemetry()["userRefreshPermitsAvailable"] == 1L
        }
    }

    @Test
    fun `queued cold load is rejected with QUEUE_WAIT_ELAPSED when no permit frees up in time`() = runBlocking {
        val h = harness(maxUser = 1, maxQueuedUser = 5, userQueueWaitMs = 150L)
        val first = async { h.service.getPlayerProfile("puuid-1", "euw1", "One", "EUW") }
        awaitCondition("first cold load must hold the only user permit") { h.inFlightSummonerCalls.get() == 1 }

        val ex = assertThrows<ProfileRefreshCapacityException> {
            runBlocking { h.service.getPlayerProfile("puuid-2", "euw1", "Two", "EUW") }
        }
        assertEquals(ProfileRefreshCapacityException.Reason.QUEUE_WAIT_ELAPSED, ex.reason)
        assertEquals(0L, h.service.getRefreshBudgetTelemetry()["userRefreshesQueued"])

        h.gate.complete(Unit)
        first.await()
    }

    @Test
    fun `queued cold load proceeds once a permit is released`() = runBlocking {
        val h = harness(maxUser = 1, maxQueuedUser = 5, userQueueWaitMs = 5_000L)
        val first = async { h.service.getPlayerProfile("puuid-1", "euw1", "One", "EUW") }
        awaitCondition("first cold load must hold the only user permit") { h.inFlightSummonerCalls.get() == 1 }
        val second = async { h.service.getPlayerProfile("puuid-2", "euw1", "Two", "EUW") }
        awaitCondition("second cold load must be queued") { h.service.getRefreshBudgetTelemetry()["userRefreshesQueued"] == 1L }
        assertEquals(1, h.peakSummonerCalls.get())

        h.gate.complete(Unit)
        first.await()
        second.await()
        coVerify(exactly = 1) { h.riotApiService.getSummonerByPuuid("puuid-2", "euw1") }
    }

    @Test
    fun `cold load admission runs before the refresh and can reject it`() = runBlocking {
        val h = harness()
        h.gate.complete(Unit)
        val admissions = AtomicInteger(0)

        assertThrows<ColdProfileLoadRateLimitedException> {
            runBlocking {
                h.service.getPlayerProfile(
                    "puuid-limited", "euw1", "Limited", "EUW",
                    coldLoadAdmission = { admissions.incrementAndGet(); throw ColdProfileLoadRateLimitedException(60L) }
                )
            }
        }
        assertEquals(1, admissions.get())
        coVerify(exactly = 0) { h.riotApiService.getSummonerByPuuid(any(), any()) }

        h.service.getPlayerProfile("puuid-ok", "euw1", "Ok", "EUW", coldLoadAdmission = { admissions.incrementAndGet() })
        assertEquals(2, admissions.get())
        assertNotNull(h.service.getRefreshBudgetTelemetry())
    }
}
