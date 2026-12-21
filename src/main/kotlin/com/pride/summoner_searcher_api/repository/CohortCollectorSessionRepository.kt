package com.pride.summoner_searcher_api.repository

import com.pride.summoner_searcher_api.model.CohortCollectorSessionEntity
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.stereotype.Repository

@Repository
interface CohortCollectorSessionRepository : JpaRepository<CohortCollectorSessionEntity, String>
