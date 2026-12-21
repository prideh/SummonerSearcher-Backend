package com.pride.summoner_searcher_api.scheduler

/**
 * In-memory [CohortCollectorSessionStore] for unit tests (no JPA/database required).
 */
class InMemoryCohortCollectorSessionStore(
    initial: ContinuousCollectorSessionConfig? = null
) : CohortCollectorSessionStore {

    @Volatile
    var stored: ContinuousCollectorSessionConfig? = initial
        private set

    var saveCount: Int = 0
        private set

    var clearCount: Int = 0
        private set

    override fun load(): ContinuousCollectorSessionConfig? = stored

    override fun save(config: ContinuousCollectorSessionConfig) {
        stored = config
        saveCount++
    }

    override fun clear() {
        stored = null
        clearCount++
    }
}
