package com.pride.summoner_searcher_api.scheduler

import com.pride.summoner_searcher_api.model.CohortCollectorSessionEntity
import com.pride.summoner_searcher_api.repository.CohortCollectorSessionRepository
import org.springframework.stereotype.Component
import java.time.Instant

/**
 * Parameters of an armed continuous collector session. Persisted so the session can be re-armed after a restart.
 */
data class ContinuousCollectorSessionConfig(
    val region: String,
    val maxBatchesPerChunk: Int,
    val batchSize: Int,
    val pauseDelayMs: Long,
    val maxPauseCycles: Int,
    val armedAt: Instant,
    val armedBy: String?
)

/**
 * Persistence boundary for the armed continuous collector session (at most one session per backend).
 */
interface CohortCollectorSessionStore {
    fun load(): ContinuousCollectorSessionConfig?
    fun save(config: ContinuousCollectorSessionConfig)
    fun clear()
}

/**
 * Postgres-backed [CohortCollectorSessionStore]. Errors propagate to the caller on purpose: an admin start must
 * fail loudly if arming cannot be made durable, and an admin stop must fail loudly if the session would re-arm.
 */
@Component
class JpaCohortCollectorSessionStore(
    private val repository: CohortCollectorSessionRepository
) : CohortCollectorSessionStore {

    override fun load(): ContinuousCollectorSessionConfig? {
        val entity = repository.findById(SESSION_KEY).orElse(null) ?: return null
        return ContinuousCollectorSessionConfig(
            region = entity.region,
            maxBatchesPerChunk = entity.maxBatchesPerChunk,
            batchSize = entity.batchSize,
            pauseDelayMs = entity.pauseDelayMs,
            maxPauseCycles = entity.maxPauseCycles,
            armedAt = entity.armedAt,
            armedBy = entity.armedBy
        )
    }

    override fun save(config: ContinuousCollectorSessionConfig) {
        repository.save(
            CohortCollectorSessionEntity(
                sessionKey = SESSION_KEY,
                region = config.region,
                maxBatchesPerChunk = config.maxBatchesPerChunk,
                batchSize = config.batchSize,
                pauseDelayMs = config.pauseDelayMs,
                maxPauseCycles = config.maxPauseCycles,
                armedAt = config.armedAt,
                armedBy = config.armedBy
            )
        )
    }

    override fun clear() {
        if (repository.existsById(SESSION_KEY)) {
            repository.deleteById(SESSION_KEY)
        }
    }

    companion object {
        const val SESSION_KEY = "continuous"
    }
}
