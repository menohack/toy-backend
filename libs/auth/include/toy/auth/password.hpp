#pragma once

// Password hashing: PBKDF2-HMAC-SHA256, random 16-byte salt.
// Stored form: "pbkdf2-sha256$<iterations>$<salt hex>$<hash hex>", so the cost can be raised later
// without breaking existing hashes. (Production: argon2id.)

#include <string>
#include <string_view>

namespace toy::auth {

std::string hash_password(std::string_view password);
bool verify_password(std::string_view password, std::string_view stored);

}  // namespace toy::auth
