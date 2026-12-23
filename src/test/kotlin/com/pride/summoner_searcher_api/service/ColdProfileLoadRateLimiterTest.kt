package com.pride.summoner_searcher_api.service

import com.pride.summoner_searcher_api.exception.ColdProfileLoadRateLimitedException
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.data.redis.RedisConnectionFailureException
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.data.redis.core.script.RedisScript

class ColdProfileLoadRateLimiterTest {

    @Test
    fun `network key is the IPv4 slash 24 and the IPv6 slash 48`() {
        assertEquals("57.141.20.0/24", ColdProfileLoadRateLimiter.networkKey("57.141.20.17"))
        assertEquals("57.141.20.0/24", ColdProfileLoadRateLimiter.networkKey("57.141.20.250"))
        assertEquals("2a03:2880:f10c::/48", ColdProfileLoadRateLimiter.networkKey("2a03:2880:f10c:83:face:b00c:0:25de"))
        assertEquals("1.2.3.0/24", ColdProfileLoadRateLimiter.networkKey("::ffff:1.2.3.4"))
        assertEquals("unknown", ColdProfileLoadRateLimiter.networkKey("unknown"))
        // Never resolves host names (no DNS lookup on the request path).
        assertEquals("example.com", ColdProfileLoadRateLimiter.networkKey("example.com"))
    }

    @Test
    fun `admitted request passes per-IP and per-network keys and limits to the script`() {
        val redis = mockk<StringRedisTemplate>()
        val keys = slot<List<String>>()
        every { redis.execute(any<RedisScript<List<*>>>(), capture(keys), *anyVararg()) } returns listOf(1L, 0L)
        val limiter = ColdProfileLoadRateLimiter(redis, perIpLimit = 6L, perNetworkLimit = 30L, windowSeconds = 600L)

        val decision = limiter.tryConsume("57.141.20.17")

        assertTrue(decision.allowed)
        assertEquals(
            listOf("ratelimit:profile-cold:ip:57.141.20.17", "ratelimit:profile-cold:net:57.141.20.0/24"),
            keys.captured
        )
        verify { redis.execute(any<RedisScript<List<*>>>(), any<List<String>>(), "6", "30", "600000") }
    }

    @Test
    fun `rejected request maps the remaining window to Retry-After seconds`() {
        val redis = mockk<StringRedisTemplate>()
        every { redis.execute(any<RedisScript<List<*>>>(), any<List<String>>(), *anyVararg()) } returns listOf(0L, 4_200L)
        val limiter = ColdProfileLoadRateLimiter(redis)

        val decision = limiter.tryConsume("57.141.20.17")

        assertFalse(decision.allowed)
        assertEquals(5L, decision.retryAfterSeconds)
        val ex = assertThrows<ColdProfileLoadRateLimitedException> { limiter.admissionFor("57.141.20.17").admit() }
        assertEquals(5L, ex.retryAfterSeconds)
    }

    @Test
    fun `admission consumes budget at most once per request`() {
        val redis = mockk<StringRedisTemplate>()
        every { redis.execute(any<RedisScript<List<*>>>(), any<List<String>>(), *anyVararg()) } returns listOf(1L, 0L)
        val admission = ColdProfileLoadRateLimiter(redis).admissionFor("10.0.0.1")

        admission.admit()
        admission.admit()

        verify(exactly = 1) { redis.execute(any<RedisScript<List<*>>>(), any<List<String>>(), *anyVararg()) }
    }

    @Test
    fun `redis outage admits the request`() {
        val redis = mockk<StringRedisTemplate>()
        every { redis.execute(any<RedisScript<List<*>>>(), any<List<String>>(), *anyVararg()) } throws
            RedisConnectionFailureException("down")

        assertTrue(ColdProfileLoadRateLimiter(redis).tryConsume("57.141.20.17").allowed)
    }

    @Test
    fun `disabled limiter never touches redis`() {
        val redis = mockk<StringRedisTemplate>()
        ColdProfileLoadRateLimiter(redis, enabled = false).admissionFor("57.141.20.17").admit()
        verify(exactly = 0) { redis.execute(any<RedisScript<List<*>>>(), any<List<String>>(), *anyVararg()) }
    }
}
