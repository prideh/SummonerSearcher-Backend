package com.pride.summoner_searcher_api.dto

data class LiveStatusPlayerQuery(
    val region: String = "",
    val puuid: String? = null,
    val gameName: String? = null,
    val tagLine: String? = null
)

data class LiveStatusBatchRequest(
    val players: List<LiveStatusPlayerQuery> = emptyList()
)

data class LiveStatusEntryDto(
    val status: String, // "live" | "offline" | "unknown"
    val gameMode: String? = null,
    val queueId: Long? = null,
    val gameStartTime: Long? = null,
    val checkedAtMs: Long = 0L
)

data class LiveStatusBatchResponse(
    val statuses: Map<String, LiveStatusEntryDto>
)
