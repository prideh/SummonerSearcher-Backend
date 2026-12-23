package com.pride.summoner_searcher_api.controller

import io.kotest.core.spec.style.BehaviorSpec
import io.kotest.matchers.shouldBe
import io.mockk.every
import io.mockk.mockk
import org.h2.jdbcx.JdbcDataSource
import org.springframework.http.HttpStatus
import java.sql.SQLException
import javax.sql.DataSource

class HealthControllerBehaviorTest : BehaviorSpec({

    Given("The /api/health/ready readiness probe used by the deploy pipeline") {
        When("the database answers select 1") {
            Then("it returns 200 UP") {
                val dataSource = JdbcDataSource().apply {
                    setURL("jdbc:h2:mem:health-ready;DB_CLOSE_DELAY=-1")
                }
                val response = HealthController(dataSource).ready()
                response.statusCode shouldBe HttpStatus.OK
                response.body shouldBe mapOf("status" to "UP")
            }
        }

        When("no database connection can be obtained") {
            Then("it returns 503 DOWN without leaking error details") {
                val dataSource = mockk<DataSource> {
                    every { getConnection() } throws SQLException("connection refused: secret-host:5432")
                }
                val response = HealthController(dataSource).ready()
                response.statusCode shouldBe HttpStatus.SERVICE_UNAVAILABLE
                response.body shouldBe mapOf("status" to "DOWN")
            }
        }
    }

    Given("The /api/health/live liveness probe used by the container HEALTHCHECK") {
        When("the database is unreachable") {
            Then("it still returns 200 UP without touching the database") {
                val dataSource = mockk<DataSource> {
                    every { getConnection() } throws SQLException("connection refused")
                }
                val response = HealthController(dataSource).live()
                response.statusCode shouldBe HttpStatus.OK
                response.body shouldBe mapOf("status" to "UP")
            }
        }
    }
})
