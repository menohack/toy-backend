#pragma once

// Bearer tokens: JWT, HS256 (HMAC-SHA256 with a secret shared by account and gateway).
// account signs them; the gateway verifies them locally on every request, with no call to account.
// Production would use an asymmetric algorithm (RS256/EdDSA) so the gateway holds only a public key,
// plus short expiry with refresh tokens and a revocation list.

#include <chrono>
#include <optional>
#include <string>
#include <string_view>

namespace toy::auth {

struct Claims {
    std::string player_id;  // "sub"
    std::string username;   // "name"
    std::int64_t expires_at = 0;  // "exp", unix seconds
};

std::string sign_token(const Claims& claims, std::string_view secret);

// The claims if the signature matches and the token hasn't expired; nullopt otherwise.
std::optional<Claims> verify_token(std::string_view token, std::string_view secret);

// "Authorization: Bearer <token>" -> "<token>", or empty.
std::string_view bearer(std::string_view authorization_header);

}  // namespace toy::auth
