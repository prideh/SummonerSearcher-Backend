package com.pride.summoner_searcher_api.controller

import com.pride.summoner_searcher_api.model.User
import com.pride.summoner_searcher_api.repository.RefreshTokenRepository
import com.pride.summoner_searcher_api.repository.UserRepository
import com.pride.summoner_searcher_api.service.EncryptionService
import com.pride.summoner_searcher_api.service.TwoFactorAuthService
import com.pride.summoner_searcher_api.service.UserService
import io.kotest.core.spec.style.BehaviorSpec
import io.kotest.matchers.shouldBe
import io.mockk.clearMocks
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.springframework.http.HttpStatus
import org.springframework.security.crypto.password.PasswordEncoder
import java.util.Optional

class UserControllerDisplayNameTest : BehaviorSpec({
    val userRepository = mockk<UserRepository>(relaxed = true)
    val passwordEncoder = mockk<PasswordEncoder>(relaxed = true)
    val twoFactorAuthService = mockk<TwoFactorAuthService>(relaxed = true)
    val encryptionService = mockk<EncryptionService>(relaxed = true)
    val userService = mockk<UserService>(relaxed = true)
    val refreshTokenRepository = mockk<RefreshTokenRepository>(relaxed = true)

    val controller = UserController(
        userRepository = userRepository,
        passwordEncoder = passwordEncoder,
        twoFactorAuthService = twoFactorAuthService,
        encryptionService = encryptionService,
        userService = userService,
        refreshTokenRepository = refreshTokenRepository
    )

    Given("The /api/user/display-name endpoints") {
        When("getting the display name when none is set") {
            Then("it returns 200 OK with displayName = null") {
                clearMocks(userRepository)
                val user = User(id = 1L, email = "mahdi@example.com", hashedPassword = "hash")
                every { userRepository.findById(1L) } returns Optional.of(user)

                val response = controller.getDisplayName(user)

                response.statusCode shouldBe HttpStatus.OK
                response.body shouldBe DisplayNameResponse(displayName = null)
            }
        }

        When("setting a display name via PUT") {
            Then("it trims, caps at 40 chars, and saves it on the user") {
                clearMocks(userRepository)
                val user = User(id = 2L, email = "mahdi@example.com", hashedPassword = "hash")
                every { userRepository.findById(2L) } returns Optional.of(user)
                every { userRepository.save(any()) } answers { firstArg() }

                val response = controller.updateDisplayName(user, DisplayNameRequest("  Mahdi  "))

                response.statusCode shouldBe HttpStatus.OK
                response.body shouldBe DisplayNameResponse(displayName = "Mahdi")
                user.displayName shouldBe "Mahdi"
                verify(exactly = 1) { userRepository.save(user) }

                val longName = "A".repeat(60)
                val longResponse = controller.updateDisplayName(user, DisplayNameRequest(longName))
                longResponse.body shouldBe DisplayNameResponse(displayName = "A".repeat(40))
                user.displayName shouldBe "A".repeat(40)
            }
        }

        When("clearing the display name via PUT with blank or null") {
            Then("it clears displayName to null and saves") {
                clearMocks(userRepository)
                val user = User(
                    id = 3L,
                    email = "mahdi@example.com",
                    hashedPassword = "hash",
                    displayName = "Mahdi"
                )
                every { userRepository.findById(3L) } returns Optional.of(user)
                every { userRepository.save(any()) } answers { firstArg() }

                val response = controller.updateDisplayName(user, DisplayNameRequest("   "))

                response.statusCode shouldBe HttpStatus.OK
                response.body shouldBe DisplayNameResponse(displayName = null)
                user.displayName shouldBe null
                verify(exactly = 1) { userRepository.save(user) }
            }
        }
    }
})
