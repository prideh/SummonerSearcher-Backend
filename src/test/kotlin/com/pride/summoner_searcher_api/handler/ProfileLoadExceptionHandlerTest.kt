package com.pride.summoner_searcher_api.handler

import com.pride.summoner_searcher_api.exception.ColdProfileLoadRateLimitedException
import com.pride.summoner_searcher_api.exception.ProfileRefreshCapacityException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus

class ProfileLoadExceptionHandlerTest {

    private val handler = GlobalExceptionHandler()

    @Test
    fun `refresh capacity exhaustion maps to 503 with Retry-After`() {
        val response = handler.handleProfileRefreshCapacityException(
            ProfileRefreshCapacityException(15L, ProfileRefreshCapacityException.Reason.QUEUE_FULL)
        )
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, response.statusCode)
        assertEquals("15", response.headers.getFirst(HttpHeaders.RETRY_AFTER))
        assertEquals(503, response.body?.get("status"))
    }

    @Test
    fun `cold load rate limit maps to 429 with Retry-After`() {
        val response = handler.handleColdProfileLoadRateLimitedException(ColdProfileLoadRateLimitedException(42L))
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, response.statusCode)
        assertEquals("42", response.headers.getFirst(HttpHeaders.RETRY_AFTER))
        assertEquals(429, response.body?.get("status"))
    }
}
