package com.pride.summoner_searcher_api.controller

import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import javax.sql.DataSource

/**
 * Readiness probe used by the deploy pipeline (and by humans) to decide whether a freshly
 * started backend container may replace the running one.
 *
 * It deliberately depends only on things this process owns: the HTTP stack is up and a
 * pooled Postgres connection can execute `select 1`. It never calls Riot, so a Riot outage,
 * rate limit or expired API key cannot block a deploy.
 */
@RestController
@RequestMapping("/api/health")
class HealthController(dataSource: DataSource) {
    private val logger = LoggerFactory.getLogger(javaClass)

    private val jdbcTemplate = JdbcTemplate(dataSource).apply {
        queryTimeout = QUERY_TIMEOUT_SECONDS
    }

    companion object {
        private const val QUERY_TIMEOUT_SECONDS = 2
    }

    /**
     * Liveness probe for the container HEALTHCHECK (watched by the autoheal sidecar).
     *
     * It touches nothing but the request path itself: acceptor, poller, a Tomcat worker thread, the security filter
     * chain and the dispatcher. If any of those is dead or exhausted (e.g. the Acceptor thread died with the heap, or
     * every worker is blocked) the probe times out and the container is restarted. It deliberately does NOT check
     * Postgres or memory: restarting the backend cannot fix a database outage, and high heap is handled by the
     * refresh memory guard and, as a last resort, by -XX:+ExitOnOutOfMemoryError.
     */
    @GetMapping("/live")
    fun live(): ResponseEntity<Map<String, String>> = ResponseEntity.ok(mapOf("status" to "UP"))

    @GetMapping("/ready")
    fun ready(): ResponseEntity<Map<String, String>> {
        val databaseReachable = try {
            jdbcTemplate.queryForObject("select 1", Int::class.java) == 1
        } catch (e: Exception) {
            logger.warn("Readiness check failed: database not reachable ({})", e.javaClass.simpleName)
            false
        }

        return if (databaseReachable) {
            ResponseEntity.ok(mapOf("status" to "UP"))
        } else {
            ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(mapOf("status" to "DOWN"))
        }
    }
}
