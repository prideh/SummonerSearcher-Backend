package com.pride.summoner_searcher_api.exception

/**
 * A user-triggered profile refresh (cold load or explicit refresh) could not be admitted: the global refresh budget
 * is exhausted (queue full / queue wait elapsed) or the heap is critically full. Mapped to HTTP 503 + Retry-After.
 */
class ProfileRefreshCapacityException(
    val retryAfterSeconds: Long,
    val reason: Reason
) : RuntimeException("Profile refresh capacity exhausted ($reason)") {
    enum class Reason { QUEUE_FULL, QUEUE_WAIT_ELAPSED, MEMORY_CRITICAL }
}

/**
 * The client exceeded the cold profile load budget for its IP or network prefix. Mapped to HTTP 429 + Retry-After.
 */
class ColdProfileLoadRateLimitedException(
    val retryAfterSeconds: Long
) : RuntimeException("Cold profile load rate limit exceeded")
