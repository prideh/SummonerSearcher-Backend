package com.pride.summoner_searcher_api.service

import com.pride.summoner_searcher_api.exception.ColdProfileLoadRateLimitedException
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.data.redis.core.script.DefaultRedisScript
import org.springframework.stereotype.Component
import java.net.Inet4Address
import java.net.Inet6Address
import java.net.InetAddress
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Per-client budget for cold profile loads (cache miss / explicit refresh), which each run a chunked season
 * backfill. Cached, fresh and stale serves are never counted.
 *
 * Two fixed windows are enforced atomically in Redis (so counters survive restarts): one per client IP and one per
 * network prefix (/24 for IPv4, /48 for IPv6), because the Dec 23 burst came from 45 rotating IPs in a single /24.
 * A rejected attempt does not consume budget.
 *
 * The client IP is `HttpServletRequest.remoteAddr`, which Tomcat's RemoteIpValve
 * (`server.forward-headers-strategy=native`) resolves from X-Forwarded-For by skipping trusted private-network
 * proxies from the right, so a client cannot spoof it by sending its own X-Forwarded-For header.
 *
 * If Redis is unreachable the limiter admits the load and logs a warning: the global refresh budget and memory
 * guard in [PlayerCacheService] still bound the work, and a Redis outage must not take profile search down.
 */
@Component
class ColdProfileLoadRateLimiter(
    private val redisTemplate: StringRedisTemplate,
    @Value("\${profile.cold-load.rate-limit.enabled:true}")
    private val enabled: Boolean = true,
    @Value("\${profile.cold-load.rate-limit.per-ip:6}")
    private val perIpLimit: Long = 6L,
    @Value("\${profile.cold-load.rate-limit.per-network:30}")
    private val perNetworkLimit: Long = 30L,
    @Value("\${profile.cold-load.rate-limit.window-seconds:600}")
    private val windowSeconds: Long = 600L
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    init {
        require(perIpLimit >= 1L && perNetworkLimit >= 1L) { "profile.cold-load.rate-limit limits must be >= 1" }
        require(windowSeconds >= 1L) { "profile.cold-load.rate-limit.window-seconds must be >= 1" }
    }

    data class Decision(val allowed: Boolean, val retryAfterSeconds: Long)

    /** Admission for one HTTP request: consumes budget at most once even if several cold-load paths are tried. */
    fun admissionFor(clientAddress: String?): ColdLoadAdmission {
        if (!enabled) return ColdLoadAdmission.UNLIMITED
        val consumed = AtomicBoolean(false)
        return ColdLoadAdmission {
            if (consumed.compareAndSet(false, true)) {
                val decision = tryConsume(clientAddress)
                if (!decision.allowed) {
                    throw ColdProfileLoadRateLimitedException(decision.retryAfterSeconds)
                }
            }
        }
    }

    internal fun tryConsume(clientAddress: String?): Decision {
        val address = clientAddress?.trim()?.takeIf { it.isNotEmpty() } ?: "unknown"
        val keys = listOf("$KEY_PREFIX:ip:$address", "$KEY_PREFIX:net:${networkKey(address)}")
        val windowMs = windowSeconds * 1000L
        val result = try {
            redisTemplate.execute(SCRIPT, keys, perIpLimit.toString(), perNetworkLimit.toString(), windowMs.toString())
        } catch (e: Exception) {
            logger.warn("Cold profile load rate limit unavailable (Redis error: {}); admitting request.", e.toString())
            return Decision(allowed = true, retryAfterSeconds = 0L)
        }
        val allowed = (result?.getOrNull(0) as? Number)?.toLong() == 1L
        if (allowed) return Decision(allowed = true, retryAfterSeconds = 0L)
        val retryAfterMs = (result?.getOrNull(1) as? Number)?.toLong()?.takeIf { it > 0L } ?: windowMs
        logger.info("Cold profile load rate limited for client {} (retry after {} ms).", address, retryAfterMs)
        return Decision(allowed = false, retryAfterSeconds = ((retryAfterMs + 999L) / 1000L).coerceAtLeast(1L))
    }

    companion object {
        private const val KEY_PREFIX = "ratelimit:profile-cold"
        private val IPV4_LITERAL = Regex("""^\d{1,3}(\.\d{1,3}){3}$""")

        /** /24 for IPv4, /48 for IPv6; non-literal values (never produced by Tomcat) are used as-is. */
        internal fun networkKey(address: String): String {
            // Only parse IP literals: InetAddress.getByName on a hostname would trigger a DNS lookup.
            if (!IPV4_LITERAL.matches(address) && !address.contains(':')) return address
            val parsed = try {
                InetAddress.getByName(address)
            } catch (_: Exception) {
                return address
            }
            val bytes = parsed.address
            return when (parsed) {
                is Inet4Address -> "${bytes[0].toUByte()}.${bytes[1].toUByte()}.${bytes[2].toUByte()}.0/24"
                is Inet6Address -> (0 until 6 step 2).joinToString(":", postfix = "::/48") { i ->
                    (((bytes[i].toInt() and 0xFF) shl 8) or (bytes[i + 1].toInt() and 0xFF)).toString(16)
                }
                else -> address
            }
        }

        /**
         * KEYS[1] = per-IP counter, KEYS[2] = per-network counter; ARGV = ipLimit, networkLimit, windowMs.
         * Returns {1, 0} when admitted (both counters incremented) or {0, retryAfterMs} when either is exhausted.
         */
        private val SCRIPT = DefaultRedisScript(
            """
            local limits = { tonumber(ARGV[1]), tonumber(ARGV[2]) }
            local window = tonumber(ARGV[3])
            for i = 1, 2 do
              local count = tonumber(redis.call('GET', KEYS[i]) or '0')
              if count >= limits[i] then
                local ttl = redis.call('PTTL', KEYS[i])
                if ttl < 0 then
                  redis.call('PEXPIRE', KEYS[i], window)
                  ttl = window
                end
                return { 0, ttl }
              end
            end
            for i = 1, 2 do
              if redis.call('INCR', KEYS[i]) == 1 then
                redis.call('PEXPIRE', KEYS[i], window)
              end
            end
            return { 1, 0 }
            """.trimIndent(),
            List::class.java
        )
    }
}
