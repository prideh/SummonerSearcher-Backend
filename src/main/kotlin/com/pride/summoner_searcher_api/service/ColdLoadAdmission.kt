package com.pride.summoner_searcher_api.service

/**
 * Admission hook invoked right before a request starts a user-triggered cold profile load (cache miss or explicit
 * refresh). Implementations throw [com.pride.summoner_searcher_api.exception.ColdProfileLoadRateLimitedException]
 * to reject the load. Cached/fresh/stale serves never call it.
 */
fun interface ColdLoadAdmission {
    fun admit()

    companion object {
        /** For internal callers (CLI tools, tests) that are not subject to per-client limits. */
        val UNLIMITED: ColdLoadAdmission = ColdLoadAdmission { }
    }
}
