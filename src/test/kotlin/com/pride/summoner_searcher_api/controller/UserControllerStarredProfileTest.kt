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

class UserControllerStarredProfileTest : BehaviorSpec({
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

    Given("The /api/user/starred-profile endpoints") {
        When("getting the starred profile for a user with no star") {
            Then("it returns 200 OK with starredProfile = null") {
                clearMocks(userRepository)
                val user = User(id = 1L, email = "mahdi@example.com", hashedPassword = "hash")
                every { userRepository.findById(1L) } returns Optional.of(user)

                val response = controller.getStarredProfile(user)

                response.statusCode shouldBe HttpStatus.OK
                response.body shouldBe StarredProfileResponse(starredProfile = null)
            }
        }

        When("getting the starred profile for a user who has one saved") {
            Then("it returns 200 OK with the saved StarredProfileDto") {
                clearMocks(userRepository)
                val user = User(
                    id = 2L,
                    email = "mahdi@example.com",
                    hashedPassword = "hash",
                    starredGameName = "Lagily",
                    starredTagLine = "lol",
                    starredRegion = "EUW1"
                )
                every { userRepository.findById(2L) } returns Optional.of(user)

                val response = controller.getStarredProfile(user)

                response.statusCode shouldBe HttpStatus.OK
                response.body shouldBe StarredProfileResponse(
                    starredProfile = StarredProfileDto(
                        gameName = "Lagily",
                        tagLine = "lol",
                        region = "EUW1"
                    )
                )
            }
        }

        When("setting a starred profile via PUT") {
            Then("it trims and saves the fields on the user and returns the saved profile") {
                clearMocks(userRepository)
                val user = User(id = 3L, email = "mahdi@example.com", hashedPassword = "hash")
                every { userRepository.findById(3L) } returns Optional.of(user)
                every { userRepository.save(any()) } answers { firstArg() }

                val response = controller.updateStarredProfile(
                    user,
                    StarredProfileRequest(
                        gameName = "  Agurin ",
                        tagLine = " EUW ",
                        region = " EUW1 "
                    )
                )

                response.statusCode shouldBe HttpStatus.OK
                response.body shouldBe StarredProfileResponse(
                    starredProfile = StarredProfileDto(
                        gameName = "Agurin",
                        tagLine = "EUW",
                        region = "EUW1"
                    )
                )
                user.starredGameName shouldBe "Agurin"
                user.starredTagLine shouldBe "EUW"
                user.starredRegion shouldBe "EUW1"
                verify(exactly = 1) { userRepository.save(user) }
            }
        }

        When("clearing a starred profile via PUT with null/blank fields") {
            Then("it clears all three columns on the user and returns starredProfile = null") {
                clearMocks(userRepository)
                val user = User(
                    id = 4L,
                    email = "mahdi@example.com",
                    hashedPassword = "hash",
                    starredGameName = "Agurin",
                    starredTagLine = "EUW",
                    starredRegion = "EUW1"
                )
                every { userRepository.findById(4L) } returns Optional.of(user)
                every { userRepository.save(any()) } answers { firstArg() }

                val response = controller.updateStarredProfile(user, StarredProfileRequest())

                response.statusCode shouldBe HttpStatus.OK
                response.body shouldBe StarredProfileResponse(starredProfile = null)
                user.starredGameName shouldBe null
                user.starredTagLine shouldBe null
                user.starredRegion shouldBe null
                verify(exactly = 1) { userRepository.save(user) }
            }
        }

        When("sending partial starred profile fields") {
            Then("it returns 400 Bad Request without saving") {
                clearMocks(userRepository)
                val user = User(id = 5L, email = "mahdi@example.com", hashedPassword = "hash")
                every { userRepository.findById(5L) } returns Optional.of(user)

                val response = controller.updateStarredProfile(
                    user,
                    StarredProfileRequest(gameName = "Agurin", tagLine = null, region = "EUW1")
                )

                response.statusCode shouldBe HttpStatus.BAD_REQUEST
                verify(exactly = 0) { userRepository.save(any()) }
            }
        }
    }
})
