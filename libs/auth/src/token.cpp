#include "toy/auth/token.hpp"

#include <nlohmann/json.hpp>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>

#include "encoding.hpp"

namespace toy::auth {
namespace {

std::string hmac_sha256(std::string_view key, std::string_view data) {
    unsigned char out[EVP_MAX_MD_SIZE];
    unsigned int len = 0;
    HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()),
         reinterpret_cast<const unsigned char*>(data.data()), data.size(), out, &len);
    return std::string(reinterpret_cast<char*>(out), len);
}

std::int64_t now_seconds() {
    return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch())
        .count();
}

const std::string kHeader = detail::base64url_encode(R"({"alg":"HS256","typ":"JWT"})");

}  // namespace

std::string sign_token(const Claims& claims, std::string_view secret) {
    nlohmann::json payload = {{"sub", claims.player_id}, {"name", claims.username}, {"exp", claims.expires_at}};
    std::string signing_input = kHeader + "." + detail::base64url_encode(payload.dump());
    return signing_input + "." + detail::base64url_encode(hmac_sha256(secret, signing_input));
}

std::optional<Claims> verify_token(std::string_view token, std::string_view secret) {
    auto dot1 = token.find('.');
    auto dot2 = token.rfind('.');
    if (dot1 == std::string_view::npos || dot1 == dot2) return std::nullopt;

    auto signing_input = token.substr(0, dot2);
    auto sig = detail::base64url_decode(token.substr(dot2 + 1));
    auto expected = hmac_sha256(secret, signing_input);
    // Constant-time compare: don't leak how many leading bytes matched.
    if (!sig || sig->size() != expected.size() || CRYPTO_memcmp(sig->data(), expected.data(), expected.size()) != 0)
        return std::nullopt;
    // Only HS256 is accepted, so a token can't pick a weaker algorithm ("alg":"none" attacks).
    if (token.substr(0, dot1) != kHeader) return std::nullopt;

    auto payload = detail::base64url_decode(token.substr(dot1 + 1, dot2 - dot1 - 1));
    if (!payload) return std::nullopt;
    auto j = nlohmann::json::parse(*payload, nullptr, /*allow_exceptions=*/false);
    if (j.is_discarded() || !j.contains("sub") || !j.contains("exp")) return std::nullopt;

    Claims c{j["sub"].get<std::string>(), j.value("name", ""), j["exp"].get<std::int64_t>()};
    if (c.expires_at <= now_seconds()) return std::nullopt;
    return c;
}

std::string_view bearer(std::string_view header) {
    constexpr std::string_view prefix = "Bearer ";
    return header.starts_with(prefix) ? header.substr(prefix.size()) : std::string_view{};
}

}  // namespace toy::auth
