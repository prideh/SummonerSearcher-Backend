package com.pride.summoner_searcher_api.controller

import com.pride.summoner_searcher_api.annotation.CurrentUser
import com.pride.summoner_searcher_api.model.User
import com.pride.summoner_searcher_api.repository.UserRepository
import com.pride.summoner_searcher_api.service.EncryptionService
import com.pride.summoner_searcher_api.service.TwoFactorAuthService
import com.pride.summoner_searcher_api.service.UserService
import org.springframework.beans.factory.annotation.Value
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.security.crypto.password.PasswordEncoder
import org.springframework.transaction.annotation.Transactional
import org.springframework.web.bind.annotation.*

data class ChangePasswordRequest(val oldPassword: String, val newPassword: String)
data class DeleteAccountRequest(val password: String)
data class TwoFactorEnableRequest(val secret: String, val code: Int)
data class TwoFactorDisableRequest(val code: Int)
data class TwoFactorEnableResponse(val secret: String, val qrCodeDataUri: String)
data class DarkModeRequest(val enabled: Boolean)
data class StarredProfileDto(val gameName: String, val tagLine: String, val region: String)
data class StarredProfileRequest(
    val gameName: String? = null,
    val tagLine: String? = null,
    val region: String? = null
)
data class StarredProfileResponse(val starredProfile: StarredProfileDto?)
data class DisplayNameRequest(val displayName: String? = null)
data class DisplayNameResponse(val displayName: String?)

/**
 * Controller for handling all user-specific actions, such as managing profile settings and account details.
 * All endpoints in this controller require the user to be authenticated.
 */
@RestController
@RequestMapping("/api/user")
class UserController(
    private val userRepository: UserRepository,
    private val passwordEncoder: PasswordEncoder,
    private val twoFactorAuthService: TwoFactorAuthService,
    private val encryptionService: EncryptionService,
    private val userService: UserService,
    private val refreshTokenRepository: com.pride.summoner_searcher_api.repository.RefreshTokenRepository
) {

    @Value("\${jwt.cookie.secure:false}")
    private var isCookieSecure: Boolean = false

    @Value("\${jwt.cookie.same-site:Strict}")
    private var cookieSameSite: String = "Strict"

    @Value("\${jwt.cookie.domain:}")
    private var cookieDomain: String = ""

    // ... (rest of the file)

    /**
     * Changes the password for the currently authenticated user.
     */
    @PostMapping("/change-password")
    @Transactional
    fun changePassword(@CurrentUser user: User, @RequestBody request: ChangePasswordRequest): ResponseEntity<String> {
        if (!passwordEncoder.matches(request.oldPassword, user.hashedPassword)) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Incorrect old password.")
        }

        user.hashedPassword = passwordEncoder.encode(request.newPassword)
        userRepository.save(user)

        return ResponseEntity.ok("Password changed successfully.")
    }

    /**
     * Deletes the account of the currently authenticated user.
     */
    @PostMapping("/delete-account")
    @Transactional
    fun deleteAccount(@CurrentUser user: User, @RequestBody request: DeleteAccountRequest): ResponseEntity<String> {
        if (user.twoFactorEnabled) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN).body("Please disable Two-Factor Authentication before deleting your account.")
        }

        if (!passwordEncoder.matches(request.password, user.hashedPassword)) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Incorrect password.")
        }

        refreshTokenRepository.deleteByUser(user)
        userRepository.delete(user)

        val cookieBuilder = org.springframework.http.ResponseCookie.from("refreshToken", "")
            .httpOnly(true)
            .secure(isCookieSecure)
            .path("/")
            .maxAge(0)
            .sameSite(cookieSameSite)

        if (cookieDomain.isNotEmpty()) {
            cookieBuilder.domain(cookieDomain)
        }

        val jwtCookie = cookieBuilder.build()

        return ResponseEntity.ok()
            .header(org.springframework.http.HttpHeaders.SET_COOKIE, jwtCookie.toString())
            .body("Account deleted successfully.")
    }

    /**
     * Starts the 2FA setup process by generating a new secret and a corresponding QR code.
     * @return A response containing the secret and the QR code data URI for the frontend to display.
     */
    @GetMapping("/2fa/enable")
    fun enableTwoFactorAuth(@CurrentUser user: User): ResponseEntity<Any> {
        val secret = twoFactorAuthService.generateNewSecret()
        val qrCodeDataUri = twoFactorAuthService.createQrCodeDataUri(secret, user.email, "SummonerSearcher")

        return ResponseEntity.ok(TwoFactorEnableResponse(secret, qrCodeDataUri))
    }

    /**
     * Verifies the 2FA code provided by the user and permanently enables 2FA for their account.
     */
    @PostMapping("/2fa/verify-enable")
    @Transactional
    fun verifyAndEnableTwoFactorAuth(@CurrentUser user: User, @RequestBody request: TwoFactorEnableRequest): ResponseEntity<String> {


        if (!twoFactorAuthService.isCodeValid(request.secret, request.code)) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Invalid 2FA code.")
        }

        user.twoFactorSecret = encryptionService.encrypt(request.secret)
        user.twoFactorEnabled = true
        userRepository.save(user)

        return ResponseEntity.ok("2FA has been enabled successfully.")
    }

    /**
     * Disables 2FA for the user after verifying a final 2FA code.
     */
    @PostMapping("/2fa/disable")
    @Transactional
    fun disableTwoFactorAuth(@CurrentUser user: User, @RequestBody request: TwoFactorDisableRequest): ResponseEntity<String> {
        if (!user.twoFactorEnabled || user.twoFactorSecret == null) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("2FA is not enabled.")
        }

        val decryptedSecret = encryptionService.decrypt(user.twoFactorSecret!!)
        if (!twoFactorAuthService.isCodeValid(decryptedSecret, request.code)) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Invalid 2FA code.")
        }

        user.twoFactorEnabled = false
        user.twoFactorSecret = null
        userRepository.save(user)

        return ResponseEntity.ok("2FA has been disabled successfully.")
    }

    /**
     * Updates the user's dark mode preference.
     */
    @PostMapping("/settings/darkmode")
    @Transactional
    fun updateDarkMode(@CurrentUser user: User, @RequestBody request: DarkModeRequest): ResponseEntity<String> {
        user.darkmodePreference = request.enabled
        userRepository.save(user)
        return ResponseEntity.ok("Dark mode preference updated.")
    }

    /**
     * Retrieves the user's recent search history.
     */
    @GetMapping("/recent-searches")
    @Transactional(readOnly = true)
    fun getRecentSearches(@CurrentUser user: User): ResponseEntity<List<com.pride.summoner_searcher_api.model.RecentSearch>> {
        val attachedUser = userRepository.findById(user.id).orElseThrow()
        return ResponseEntity.ok(attachedUser.recentSearches.toList())
    }

    /**
     * Clears the user's recent search history.
     */
    @PostMapping("/recent-searches/clear")
    @Transactional
    fun clearRecentSearches(@CurrentUser user: User): ResponseEntity<String> {
        val attachedUser = userRepository.findById(user.id).orElseThrow()
        attachedUser.recentSearches.clear()
        userRepository.save(attachedUser)
        return ResponseEntity.ok("Recent searches cleared.")
    }

    /**
     * Retrieves the currently authenticated user's starred League profile, if any.
     */
    @GetMapping("/starred-profile")
    @Transactional(readOnly = true)
    fun getStarredProfile(@CurrentUser user: User): ResponseEntity<StarredProfileResponse> {
        val attachedUser = userRepository.findById(user.id).orElseThrow()
        val gameName = attachedUser.starredGameName?.trim()?.takeIf { it.isNotEmpty() }
        val tagLine = attachedUser.starredTagLine?.trim()?.takeIf { it.isNotEmpty() }
        val region = attachedUser.starredRegion?.trim()?.takeIf { it.isNotEmpty() }

        val dto = if (gameName != null && tagLine != null && region != null) {
            StarredProfileDto(gameName = gameName, tagLine = tagLine, region = region)
        } else {
            null
        }
        return ResponseEntity.ok(StarredProfileResponse(starredProfile = dto))
    }

    /**
     * Sets or clears the currently authenticated user's starred League profile.
     * Sending null or blank fields clears the starred profile.
     */
    @PutMapping("/starred-profile")
    @Transactional
    fun updateStarredProfile(
        @CurrentUser user: User,
        @RequestBody(required = false) request: StarredProfileRequest?
    ): ResponseEntity<Any> {
        val attachedUser = userRepository.findById(user.id).orElseThrow()
        val gameName = request?.gameName?.trim()?.takeIf { it.isNotEmpty() }
        val tagLine = request?.tagLine?.trim()?.takeIf { it.isNotEmpty() }
        val region = request?.region?.trim()?.takeIf { it.isNotEmpty() }

        val allBlank = gameName == null && tagLine == null && region == null
        val allPresent = gameName != null && tagLine != null && region != null

        if (!allBlank && !allPresent) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body("gameName, tagLine, and region must all be provided together or all omitted to clear.")
        }

        if (allBlank) {
            attachedUser.starredGameName = null
            attachedUser.starredTagLine = null
            attachedUser.starredRegion = null
            userRepository.save(attachedUser)
            return ResponseEntity.ok(StarredProfileResponse(starredProfile = null))
        }

        attachedUser.starredGameName = gameName!!.take(100)
        attachedUser.starredTagLine = tagLine!!.take(50)
        attachedUser.starredRegion = region!!.take(20)
        userRepository.save(attachedUser)

        return ResponseEntity.ok(
            StarredProfileResponse(
                starredProfile = StarredProfileDto(
                    gameName = attachedUser.starredGameName!!,
                    tagLine = attachedUser.starredTagLine!!,
                    region = attachedUser.starredRegion!!
                )
            )
        )
    }

    /**
     * Retrieves the currently authenticated user's optional display name.
     */
    @GetMapping("/display-name")
    @Transactional(readOnly = true)
    fun getDisplayName(@CurrentUser user: User): ResponseEntity<DisplayNameResponse> {
        val attachedUser = userRepository.findById(user.id).orElseThrow()
        val clean = attachedUser.displayName?.trim()?.takeIf { it.isNotEmpty() }
        return ResponseEntity.ok(DisplayNameResponse(displayName = clean))
    }

    /**
     * Sets or clears the currently authenticated user's display name.
     * Blank or null values clear the display name.
     */
    @PutMapping("/display-name")
    @Transactional
    fun updateDisplayName(
        @CurrentUser user: User,
        @RequestBody(required = false) request: DisplayNameRequest?
    ): ResponseEntity<DisplayNameResponse> {
        val attachedUser = userRepository.findById(user.id).orElseThrow()
        val clean = request?.displayName?.trim()?.takeIf { it.isNotEmpty() }?.take(40)
        attachedUser.displayName = clean
        userRepository.save(attachedUser)
        return ResponseEntity.ok(DisplayNameResponse(displayName = clean))
    }
}
