#include "toy/auth/password.hpp"

#include <stdexcept>
#include <vector>

#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/rand.h>

#include "encoding.hpp"

namespace toy::auth {
namespace {

constexpr int kIterations = 10'000;  // toy cost: ~5ms; production would be far higher (or argon2id)
constexpr int kSaltBytes = 16;
constexpr int kHashBytes = 32;

std::string pbkdf2(std::string_view password, std::string_view salt, int iterations) {
    std::string out(kHashBytes, '\0');
    if (PKCS5_PBKDF2_HMAC(password.data(), static_cast<int>(password.size()),
                          reinterpret_cast<const unsigned char*>(salt.data()), static_cast<int>(salt.size()),
                          iterations, EVP_sha256(), kHashBytes, reinterpret_cast<unsigned char*>(out.data())) != 1)
        throw std::runtime_error("PBKDF2 failed");
    return out;
}

std::vector<std::string_view> split(std::string_view s, char sep) {
    std::vector<std::string_view> parts;
    size_t start = 0;
    for (size_t i = 0; i <= s.size(); ++i) {
        if (i == s.size() || s[i] == sep) {
            parts.push_back(s.substr(start, i - start));
            start = i + 1;
        }
    }
    return parts;
}

}  // namespace

std::string hash_password(std::string_view password) {
    std::string salt(kSaltBytes, '\0');
    if (RAND_bytes(reinterpret_cast<unsigned char*>(salt.data()), kSaltBytes) != 1)
        throw std::runtime_error("RAND_bytes failed");
    return "pbkdf2-sha256$" + std::to_string(kIterations) + "$" + detail::hex_encode(salt) + "$" +
           detail::hex_encode(pbkdf2(password, salt, kIterations));
}

bool verify_password(std::string_view password, std::string_view stored) {
    auto parts = split(stored, '$');
    if (parts.size() != 4 || parts[0] != "pbkdf2-sha256") return false;
    auto salt = detail::hex_decode(parts[2]);
    auto expected = detail::hex_decode(parts[3]);
    if (!salt || !expected) return false;
    auto actual = pbkdf2(password, *salt, std::stoi(std::string(parts[1])));
    return actual.size() == expected->size() && CRYPTO_memcmp(actual.data(), expected->data(), actual.size()) == 0;
}

}  // namespace toy::auth
