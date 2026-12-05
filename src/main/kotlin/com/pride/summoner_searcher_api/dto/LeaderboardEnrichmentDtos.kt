package com.pride.summoner_searcher_api.dto

data class LeaderboardEnrichmentPlayerQuery(
    val puuid: String? = null,
    val gameName: String? = null,
    val tagLine: String? = null,
    val leaguePoints: Int? = null
)

data class LeaderboardEnrichmentBatchRequest(
    val players: List<LeaderboardEnrichmentPlayerQuery> = emptyList()
)

data class LeaderboardEnrichmentEntryDto(
    val role: String? = null,
    val champions: List<String> = emptyList(),
    val lpDelta24h: Int? = null,
    val lpHistory: List<Int> = emptyList()
)

data class LeaderboardEnrichmentBatchResponse(
    val enrichments: Map<String, LeaderboardEnrichmentEntryDto>
)
