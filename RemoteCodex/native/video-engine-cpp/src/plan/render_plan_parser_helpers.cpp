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

BindingPaths parseBindingPaths(const std::string& bindingsBlock) {
    BindingPaths bindings;
    size_t pos = 0;
    const size_t end = bindingsBlock.size();
    velox::json::detail::skipWhitespace(bindingsBlock, pos, end);
    if (pos >= end || bindingsBlock[pos++] != '{') return bindings;
    while (true) {
        velox::json::detail::skipWhitespace(bindingsBlock, pos, end);
        if (pos >= end || bindingsBlock[pos] == '}') return bindings;
        std::string rawKey;
        if (!velox::json::detail::decodeRawString(bindingsBlock, pos, end, rawKey) ||
            !velox::json::detail::skipString(bindingsBlock, pos, end)) {
            return bindings;
        }
        velox::json::detail::skipWhitespace(bindingsBlock, pos, end);
        if (pos >= end || bindingsBlock[pos++] != ':') return bindings;
        velox::json::detail::skipWhitespace(bindingsBlock, pos, end);
        const size_t valueStart = pos;
        if (!velox::json::detail::skipValue(bindingsBlock, pos, end)) return bindings;
        if (valueStart < pos && bindingsBlock[valueStart] == '"') {
            std::string rawValue;
            if (velox::json::detail::decodeRawString(
                    bindingsBlock, valueStart, pos, rawValue)) {
                std::string key;
                std::string value;
                if (!velox::json::decodeJsonEscapes(rawKey, key) ||
                    !velox::json::decodeJsonEscapes(rawValue, value)) return {};
                bindings.try_emplace(std::move(key), std::move(value));
            }
        }
        velox::json::detail::skipWhitespace(bindingsBlock, pos, end);
        if (pos >= end || bindingsBlock[pos] == '}') return bindings;
        if (bindingsBlock[pos++] != ',') return bindings;
    }
}

const std::string* bindingPathFor(const BindingPaths& bindings,
                                 const std::string& assetId) {
    const auto it = bindings.find(assetId);
    return it == bindings.end() ? nullptr : &it->second;
}

} // namespace velox::plan::detail
