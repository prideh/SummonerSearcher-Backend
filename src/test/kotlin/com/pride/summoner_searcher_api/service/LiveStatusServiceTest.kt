package com.pride.summoner_searcher_api.service

import com.pride.summoner_searcher_api.dto.LiveStatusPlayerQuery
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.mockk
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class LiveStatusServiceTest {

    private class FakeTimeProvider(var currentMs: Long = 1_000_000L) : TimeProvider {
        override fun now(): Long = currentMs
    }

    private fun healthyMemoryProvider(): MemoryStatsProvider = object : MemoryStatsProvider {
        override fun sample() = RawMemorySample(
            jvmHeapUsedBytes = 50L * 1024 * 1024,
            jvmHeapCommittedBytes = 100L * 1024 * 1024,
            jvmHeapMaxBytes = 200L * 1024 * 1024,
            cgroupMemoryCurrentBytes = 200L * 1024 * 1024,
            cgroupMemoryMaxBytes = 512L * 1024 * 1024
        )
    }

    private fun tightMemoryProvider(): MemoryStatsProvider = object : MemoryStatsProvider {
        override fun sample() = RawMemorySample(
            jvmHeapUsedBytes = 100L * 1024 * 1024,
            jvmHeapCommittedBytes = 150L * 1024 * 1024,
            jvmHeapMaxBytes = 200L * 1024 * 1024,
            cgroupMemoryCurrentBytes = 403L * 1024 * 1024,
            cgroupMemoryMaxBytes = 512L * 1024 * 1024
        )
    }

    @Test
    fun `caches live and 404 offline responses for 90s TTL`() = runBlocking {
        val riotApiService = mockk<RiotApiService>()
        val time = FakeTimeProvider()
        val service = LiveStatusService(
            riotApiService = riotApiService,
            timeProvider = time,
            memoryStatsProvider = healthyMemoryProvider()
        )

        coEvery { riotApiService.probeActiveGameStatus("puuid-live", "euw1") } returns
            RiotApiService.ActiveGameProbeResult.Live("CLASSIC", 420L, 123456L)
        coEvery { riotApiService.probeActiveGameStatus("puuid-off", "euw1") } returns
            RiotApiService.ActiveGameProbeResult.Offline

        val req = listOf(
            LiveStatusPlayerQuery(region = "EUW1", puuid = "puuid-live"),
            LiveStatusPlayerQuery(region = "EUW1", puuid = "puuid-off")
        )
        val first = service.getBatchLiveStatuses(req)
        assertEquals("live", first.statuses["EUW1:puuid-live"]?.status)
        assertEquals("CLASSIC", first.statuses["EUW1:puuid-live"]?.gameMode)
        assertEquals(420L, first.statuses["EUW1:puuid-live"]?.queueId)
        assertEquals("offline", first.statuses["EUW1:puuid-off"]?.status)

        // Within 90s TTL: 0 additional Riot calls
        time.currentMs += 60_000L
        val second = service.getBatchLiveStatuses(req)
        assertEquals("live", second.statuses["EUW1:puuid-live"]?.status)
        assertEquals("offline", second.statuses["EUW1:puuid-off"]?.status)
        coVerify(exactly = 1) { riotApiService.probeActiveGameStatus("puuid-live", "euw1") }
        coVerify(exactly = 1) { riotApiService.probeActiveGameStatus("puuid-off", "euw1") }

        // Past 90s TTL: refreshes
        time.currentMs += 31_000L
        service.getBatchLiveStatuses(req)
        coVerify(exactly = 2) { riotApiService.probeActiveGameStatus("puuid-live", "euw1") }
        coVerify(exactly = 2) { riotApiService.probeActiveGameStatus("puuid-off", "euw1") }
    }

    @Test
    fun `429 triggers regional backoff and returns unknown without caching offline`() = runBlocking {
        val riotApiService = mockk<RiotApiService>()
        val time = FakeTimeProvider()
        val service = LiveStatusService(
            riotApiService = riotApiService,
            timeProvider = time,
            memoryStatsProvider = healthyMemoryProvider()
        )

        coEvery { riotApiService.probeActiveGameStatus("p1", "kr") } returns
            RiotApiService.ActiveGameProbeResult.RateLimited(30_000L)

        val first = service.getBatchLiveStatuses(listOf(LiveStatusPlayerQuery(region = "KR", puuid = "p1")))
        assertEquals("unknown", first.statuses["KR:p1"]?.status)

        // Second player on KR during backoff should also return unknown with 0 Riot calls
        val second = service.getBatchLiveStatuses(listOf(LiveStatusPlayerQuery(region = "KR", puuid = "p2")))
        assertEquals("unknown", second.statuses["KR:p2"]?.status)
        coVerify(exactly = 1) { riotApiService.probeActiveGameStatus("p1", "kr") }
        coVerify(exactly = 0) { riotApiService.probeActiveGameStatus("p2", "kr") }
    }

    @Test
    fun `memory headroom guard skips upstream calls and returns unknown when above 78 percent`() = runBlocking {
        val riotApiService = mockk<RiotApiService>()
        val service = LiveStatusService(
            riotApiService = riotApiService,
            timeProvider = FakeTimeProvider(),
            memoryStatsProvider = tightMemoryProvider()
        )

        val res = service.getBatchLiveStatuses(listOf(LiveStatusPlayerQuery(region = "NA1", puuid = "p-guard")))
        assertEquals("unknown", res.statuses["NA1:p-guard"]?.status)
        coVerify(exactly = 0) { riotApiService.probeActiveGameStatus(any(), any()) }
    }

    @Test
    fun `single-flight deduplicates concurrent lookups for the same player`() = runBlocking {
        val riotApiService = mockk<RiotApiService>()
        val service = LiveStatusService(
            riotApiService = riotApiService,
            timeProvider = FakeTimeProvider(),
            memoryStatsProvider = healthyMemoryProvider()
        )

        coEvery { riotApiService.probeActiveGameStatus("p-sf", "euw1") } coAnswers {
            delay(50)
            RiotApiService.ActiveGameProbeResult.Live("CLASSIC", 420L, 999L)
        }

        val calls = (1..5).map {
            async {
                service.getBatchLiveStatuses(listOf(LiveStatusPlayerQuery(region = "EUW1", puuid = "p-sf")))
            }
        }.awaitAll()

        calls.forEach { assertEquals("live", it.statuses["EUW1:p-sf"]?.status) }
        coVerify(exactly = 1) { riotApiService.probeActiveGameStatus("p-sf", "euw1") }
    }

    @Test
    fun `cache respects hard size cap of 2000 entries`() = runBlocking {
        val riotApiService = mockk<RiotApiService>()
        val service = LiveStatusService(
            riotApiService = riotApiService,
            timeProvider = FakeTimeProvider(),
            memoryStatsProvider = healthyMemoryProvider()
        )
        coEvery { riotApiService.probeActiveGameStatus(any(), any()) } returns
            RiotApiService.ActiveGameProbeResult.Offline

        // Query 2050 distinct players in batches of 50
        for (batch in 0 until 41) {
            val players = (0 until 50).map { i ->
                LiveStatusPlayerQuery(region = "EUW1", puuid = "p-${batch * 50 + i}")
            }
            service.getBatchLiveStatuses(players)
        }
        assertTrue(service.statusCacheSizeForTest() <= LiveStatusService.MAX_STATUS_CACHE_ENTRIES)
        assertEquals(LiveStatusService.MAX_STATUS_CACHE_ENTRIES, service.statusCacheSizeForTest())
    }
}
