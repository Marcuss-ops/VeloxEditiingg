#ifndef VELOX_JSON_UTILS_HPP
#define VELOX_JSON_UTILS_HPP

// Small dependency-free JSON structural scanner used by the C++ video engine.
// It is intentionally not a general-purpose DOM: callers only need the byte
// span of a named value and can then decode the scalar or copy the object /
// array block. Unlike the old string::find helpers, keys are recognized only
// as object members, never when they occur inside a URL or another string.

#include <cctype>
#include <algorithm>
#include <charconv>
#include <cstdint>
#include <regex>
#include <string>
#include <system_error>
#include <vector>

namespace velox {
namespace json {

namespace detail {

inline void skipWhitespace(const std::string& json, size_t& pos, size_t end) {
    while (pos < end && std::isspace(static_cast<unsigned char>(json[pos]))) ++pos;
}

inline bool skipString(const std::string& json, size_t& pos, size_t end) {
    if (pos >= end || json[pos] != '"') return false;
    ++pos;
    bool escaped = false;
    for (; pos < end; ++pos) {
        const char c = json[pos];
        if (escaped) {
            escaped = false;
            continue;
        }
        if (c == '\\') {
            escaped = true;
        } else if (c == '"') {
            ++pos;
            return true;
        }
    }
    return false;
}

inline bool skipValue(const std::string& json, size_t& pos, size_t end) {
    skipWhitespace(json, pos, end);
    if (pos >= end) return false;
    if (json[pos] == '"') return skipString(json, pos, end);

    if (json[pos] == '{' || json[pos] == '[') {
        const char open = json[pos];
        const char close = open == '{' ? '}' : ']';
        int depth = 0;
        bool inString = false;
        bool escaped = false;
        for (; pos < end; ++pos) {
            const char c = json[pos];
            if (inString) {
                if (escaped) escaped = false;
                else if (c == '\\') escaped = true;
                else if (c == '"') inString = false;
                continue;
            }
            if (c == '"') {
                inString = true;
            } else if (c == open) {
                ++depth;
            } else if (c == close && --depth == 0) {
                ++pos;
                return true;
            } else if ((open == '{' && c == '[') || (open == '[' && c == '{')) {
                // The outer scan has to account for both container kinds.
                size_t nested = pos;
                if (!skipValue(json, nested, end)) return false;
                pos = nested - 1;
            }
        }
        return false;
    }

    const size_t start = pos;
    while (pos < end && json[pos] != ',' && json[pos] != '}' && json[pos] != ']') ++pos;
    return pos > start;
}

inline bool decodeRawString(const std::string& json, size_t start, size_t end,
                            std::string& raw) {
    if (start >= end || json[start] != '"') return false;
    size_t pos = start;
    if (!skipString(json, pos, end) || pos == 0 || pos > end) return false;
    raw.assign(json, start + 1, pos - start - 2);
    return true;
}

inline bool findMemberValueIn(const std::string& json, size_t start, size_t end,
                              const std::string& key,
                              size_t& valueStart, size_t& valueEnd) {
    size_t pos = start;
    skipWhitespace(json, pos, end);
    if (pos >= end) return false;

    if (json[pos] == '{') {
        ++pos;
        while (true) {
            skipWhitespace(json, pos, end);
            if (pos >= end) return false;
            if (json[pos] == '}') return false;
            const size_t keyStart = pos;
            std::string memberKey;
            if (!decodeRawString(json, keyStart, end, memberKey)) return false;
            if (!skipString(json, pos, end)) return false;
            skipWhitespace(json, pos, end);
            if (pos >= end || json[pos++] != ':') return false;
            skipWhitespace(json, pos, end);
            const size_t candidateStart = pos;
            if (!skipValue(json, pos, end)) return false;
            if (memberKey == key) {
                valueStart = candidateStart;
                valueEnd = pos;
                return true;
            }
            size_t nestedStart = candidateStart;
            size_t nestedEnd = pos;
            if (findMemberValueIn(json, nestedStart, nestedEnd, key,
                                  valueStart, valueEnd)) return true;
            skipWhitespace(json, pos, end);
            if (pos >= end) return false;
            if (json[pos] == ',') {
                ++pos;
                continue;
            }
            return false;
        }
    }

    if (json[pos] == '[') {
        ++pos;
        while (true) {
            skipWhitespace(json, pos, end);
            if (pos >= end) return false;
            if (json[pos] == ']') return false;
            const size_t candidateStart = pos;
            if (!skipValue(json, pos, end)) return false;
            if (findMemberValueIn(json, candidateStart, pos, key,
                                  valueStart, valueEnd)) return true;
            skipWhitespace(json, pos, end);
            if (pos >= end) return false;
            if (json[pos] == ',') {
                ++pos;
                continue;
            }
            return false;
        }
    }
    return false;
}

inline bool findMemberValue(const std::string& json, const std::string& key,
                            size_t& valueStart, size_t& valueEnd) {
    return findMemberValueIn(json, 0, json.size(), key, valueStart, valueEnd);
}

} // namespace detail

// Canonical JSON string escaper for the C++ engine. Every emission site
// (telemetry emitter, render engine metadata, mux metrics, media utils)
// must route through this single definition (audit P2: four divergent
// copies were a semantic-drift risk). Escapes quotes, backslashes, and
// every control character below 0x20 (short-form for the named escapes,
// \u00XX for the rest).
inline std::string escapeJsonString(const std::string& value) {
    std::string out;
    out.reserve(value.size() + 4);
    static const char hex[] = "0123456789abcdef";
    for (unsigned char c : value) {
        switch (c) {
            case '"':  out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\b':  out += "\\b"; break;
            case '\f':  out += "\\f"; break;
            case '\n': out += "\\n"; break;
            case '\r': out += "\\r"; break;
            case '\t': out += "\\t"; break;
            default:
                if (c < 0x20) {
                    out += "\\u00";
                    out += hex[(c >> 4) & 0x0f];
                    out += hex[c & 0x0f];
                } else {
                    out += static_cast<char>(c);
                }
                break;
        }
    }
    return out;
}

inline std::string trim(std::string s) {
    auto notSpace = [](unsigned char c) { return !std::isspace(c); };
    s.erase(s.begin(), std::find_if(s.begin(), s.end(), notSpace));
    s.erase(std::find_if(s.rbegin(), s.rend(), notSpace).base(), s.end());
    return s;
}

inline std::string extractJsonString(const std::string& json, const std::string& key) {
    size_t start = 0;
    size_t end = 0;
    if (!detail::findMemberValue(json, key, start, end) ||
        start >= end || json[start] != '"') return {};
    std::string raw;
    if (!detail::decodeRawString(json, start, end, raw)) return {};
    return raw;
}

inline bool decodeJsonEscapes(const std::string& raw, std::string& out) {
    out.clear();
    out.reserve(raw.size());
    auto hex = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    };
    auto codeUnit = [&](size_t& pos, uint32_t& value) -> bool {
        if (raw.size() - pos < 4) return false;
        value = 0;
        for (int i = 0; i < 4; ++i) {
            const int digit = hex(raw[pos++]);
            if (digit < 0) return false;
            value = (value << 4) | static_cast<uint32_t>(digit);
        }
        return true;
    };
    for (size_t pos = 0; pos < raw.size();) {
        const unsigned char c = static_cast<unsigned char>(raw[pos++]);
        if (c < 0x20) return false;
        if (c != '\\') {
            out.push_back(static_cast<char>(c));
            continue;
        }
        if (pos == raw.size()) return false;
        switch (raw[pos++]) {
            case '"': out.push_back('"'); break;
            case '\\': out.push_back('\\'); break;
            case '/': out.push_back('/'); break;
            case 'b': out.push_back('\b'); break;
            case 'f': out.push_back('\f'); break;
            case 'n': out.push_back('\n'); break;
            case 'r': out.push_back('\r'); break;
            case 't': out.push_back('\t'); break;
            case 'u': {
                uint32_t point = 0;
                if (!codeUnit(pos, point)) return false;
                if (point >= 0xD800 && point <= 0xDBFF) {
                    if (raw.size() - pos < 6 || raw[pos] != '\\' || raw[pos + 1] != 'u') return false;
                    pos += 2;
                    uint32_t low = 0;
                    if (!codeUnit(pos, low) || low < 0xDC00 || low > 0xDFFF) return false;
                    point = 0x10000 + ((point - 0xD800) << 10) + (low - 0xDC00);
                } else if (point >= 0xDC00 && point <= 0xDFFF) {
                    return false;
                }
                if (point < 0x80) out.push_back(static_cast<char>(point));
                else if (point < 0x800) {
                    out.push_back(static_cast<char>(0xC0 | (point >> 6)));
                    out.push_back(static_cast<char>(0x80 | (point & 0x3F)));
                } else if (point < 0x10000) {
                    out.push_back(static_cast<char>(0xE0 | (point >> 12)));
                    out.push_back(static_cast<char>(0x80 | ((point >> 6) & 0x3F)));
                    out.push_back(static_cast<char>(0x80 | (point & 0x3F)));
                } else {
                    out.push_back(static_cast<char>(0xF0 | (point >> 18)));
                    out.push_back(static_cast<char>(0x80 | ((point >> 12) & 0x3F)));
                    out.push_back(static_cast<char>(0x80 | ((point >> 6) & 0x3F)));
                    out.push_back(static_cast<char>(0x80 | (point & 0x3F)));
                }
                break;
            }
            default: return false;
        }
    }
    return true;
}

inline std::string unescapeJsonString(const std::string& raw) {
    std::string out;
    return decodeJsonEscapes(raw, out) ? out : std::string{};
}

inline std::string extractJsonStringValue(const std::string& json, const std::string& key) {
    return unescapeJsonString(extractJsonString(json, key));
}

inline double extractJsonNumberValue(const std::string& json, const std::string& key, double fallback = 0.0) {
    size_t start = 0;
    size_t end = 0;
    if (!detail::findMemberValue(json, key, start, end)) return fallback;
    try {
        const std::string raw = trim(json.substr(start, end - start));
        size_t consumed = 0;
        const double value = std::stod(raw, &consumed);
        return consumed == raw.size() ? value : fallback;
    } catch (...) {
        return fallback;
    }
}

// Parses an integer JSON scalar without routing through floating point or
// allocating a temporary string. Callers handling protocol integers should
// fail closed when this returns false.
inline bool extractJsonInt64Value(const std::string& json, const std::string& key,
                                  int64_t& value) {
    size_t start = 0;
    size_t end = 0;
    if (!detail::findMemberValue(json, key, start, end)) return false;
    detail::skipWhitespace(json, start, end);
    while (end > start && std::isspace(static_cast<unsigned char>(json[end - 1]))) --end;
    if (start >= end) return false;
    const char* first = json.data() + start;
    const char* last = json.data() + end;
    const auto result = std::from_chars(first, last, value);
    return result.ec == std::errc{} && result.ptr == last;
}

inline bool extractJsonBoolValue(const std::string& json, const std::string& key, bool fallback = false) {
    size_t start = 0;
    size_t end = 0;
    if (!detail::findMemberValue(json, key, start, end)) return fallback;
    const std::string raw = trim(json.substr(start, end - start));
    if (raw == "true") return true;
    if (raw == "false") return false;
    return fallback;
}

inline bool hasJsonKey(const std::string& json, const std::string& key) {
    size_t start = 0;
    size_t end = 0;
    return detail::findMemberValue(json, key, start, end);
}

inline std::string extractArrayBlock(const std::string& json, const std::string& key) {
    size_t start = 0;
    size_t end = 0;
    if (!detail::findMemberValue(json, key, start, end) ||
        start >= end || json[start] != '[') return {};
    return json.substr(start, end - start);
}

inline std::vector<std::string> extractArrayStrings(const std::string& json, const std::string& key) {
    std::vector<std::string> values;
    auto block = extractArrayBlock(json, key);
    if (block.empty()) {
        return values;
    }
    // Manual scan: extract quoted strings without per-element regex.
    bool in_string = false;
    bool escape = false;
    size_t start = 0;
    for (size_t i = 0; i < block.size(); ++i) {
        char c = block[i];
        if (in_string) {
            if (escape) { escape = false; continue; }
            if (c == '\\') { escape = true; continue; }
            if (c == '"') {
                values.push_back(unescapeJsonString(block.substr(start, i - start)));
                in_string = false;
            }
            continue;
        }
        if (c == '"') { in_string = true; start = i + 1; }
    }
    return values;
}

inline std::vector<std::string> splitTopLevelObjects(const std::string& arrayBlock) {
    std::vector<std::string> objects;
    if (arrayBlock.size() < 2 || arrayBlock.front() != '[') {
        return objects;
    }

    bool inString = false;
    bool escape = false;
    int depth = 0;
    size_t objStart = std::string::npos;

    for (size_t i = 1; i < arrayBlock.size() - 1; ++i) {
        char c = arrayBlock[i];
        if (inString) {
            if (escape) {
                escape = false;
                continue;
            }
            if (c == '\\') {
                escape = true;
                continue;
            }
            if (c == '"') {
                inString = false;
            }
            continue;
        }

        if (c == '"') {
            inString = true;
            continue;
        }
        if (c == '{') {
            if (depth == 0) {
                objStart = i;
            }
            ++depth;
        } else if (c == '}') {
            --depth;
            if (depth == 0 && objStart != std::string::npos) {
                objects.push_back(arrayBlock.substr(objStart, i - objStart + 1));
                objStart = std::string::npos;
            }
        }
    }
    return objects;
}

} // namespace json
} // namespace velox

#endif // VELOX_JSON_UTILS_HPP
