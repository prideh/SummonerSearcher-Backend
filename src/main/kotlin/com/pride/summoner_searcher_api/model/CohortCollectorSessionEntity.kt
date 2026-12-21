package com.pride.summoner_searcher_api.model

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.Id
import jakarta.persistence.Table
import java.time.Instant

/**
 * Durable record of the armed continuous cohort collector session.
 *
 * Exactly one row (keyed by [sessionKey]) exists while an admin has armed continuous collection; the row is
 * deleted only by an explicit admin stop. On startup the collector re-arms from this row, so redeploys and
 * container restarts do not silently end 24/7 collection. Stored in Postgres rather than Redis because the
 * Redis instance may evict keys under memory pressure.
 *
 * Schema note: managed via `spring.jpa.hibernate.ddl-auto=update` (`cohort_collector_sessions` table).
 */
@Entity
@Table(name = "cohort_collector_sessions")
class CohortCollectorSessionEntity(
    @Id
    @Column(name = "session_key", nullable = false, length = 32)
    val sessionKey: String,

    @Column(nullable = false, length = 16)
    var region: String,

    @Column(name = "max_batches_per_chunk", nullable = false)
    var maxBatchesPerChunk: Int,

    @Column(name = "batch_size", nullable = false)
    var batchSize: Int,

    @Column(name = "pause_delay_ms", nullable = false)
    var pauseDelayMs: Long,

    @Column(name = "max_pause_cycles", nullable = false)
    var maxPauseCycles: Int,

    @Column(name = "armed_at", nullable = false)
    var armedAt: Instant,

    @Column(name = "armed_by", length = 255)
    var armedBy: String? = null
)
