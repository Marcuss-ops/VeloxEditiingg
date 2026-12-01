#include "render_plan_parser_internal.hpp"
#include "json_utils.hpp"

#include <utility>

namespace velox::plan::detail {

std::string extractObjectBlock(const std::string& json, const std::string& key) {
    size_t start = 0;
    size_t end = 0;
    if (!velox::json::detail::findMemberValue(json, key, start, end) ||
        start >= end || json[start] != '{') return {};
    return json.substr(start, end - start);
}

// bindingPathFor looks up "<assetId>" : "<path>" in a flat bindings object.
// Implemented as a manual scan instead of a per-call std::regex: the regex
// was constructed per lookup (audit P2: O(plan × regex-construction) at
// plan scale) and regex construction dominates the actual scan cost.
std::string bindingPathFor(const std::string& bindingsBlock, const std::string& assetId) {
    if (bindingsBlock.empty() || assetId.empty()) return {};
    const std::string needle = "\"" + assetId + "\"";
    size_t pos = 0;
    while ((pos = bindingsBlock.find(needle, pos)) != std::string::npos) {
        size_t cursor = pos + needle.size();
        while (cursor < bindingsBlock.size() &&
               std::isspace(static_cast<unsigned char>(bindingsBlock[cursor]))) {
            ++cursor;
        }
        if (cursor >= bindingsBlock.size() || bindingsBlock[cursor] != ':') {
            pos += needle.size();
            continue;
        }
        ++cursor;
        while (cursor < bindingsBlock.size() &&
               std::isspace(static_cast<unsigned char>(bindingsBlock[cursor]))) {
            ++cursor;
        }
        if (cursor >= bindingsBlock.size() || bindingsBlock[cursor] != '"') {
            pos += needle.size();
            continue;
        }
        ++cursor;
        std::string raw;
        raw.reserve(64);
        bool escape = false;
        for (; cursor < bindingsBlock.size(); ++cursor) {
            const char c = bindingsBlock[cursor];
            if (escape) {
                raw.push_back('\\');
                raw.push_back(c);
                escape = false;
                continue;
            }
            if (c == '\\') {
                escape = true;
                continue;
            }
            if (c == '"') {
                return velox::json::unescapeJsonString(std::move(raw));
            }
            raw.push_back(c);
        }
        return {}; // unterminated string: treat as absent
    }
    return {};
}

} // namespace velox::plan::detail
