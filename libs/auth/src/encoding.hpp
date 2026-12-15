#pragma once

#include <optional>
#include <string>
#include <string_view>

namespace toy::auth::detail {

std::string base64url_encode(std::string_view bytes);
std::optional<std::string> base64url_decode(std::string_view text);
std::string hex_encode(std::string_view bytes);
std::optional<std::string> hex_decode(std::string_view text);

}  // namespace toy::auth::detail
