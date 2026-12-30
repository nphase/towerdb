// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "store.hpp"
#include <charconv>
#include <cstdint>
#include <fstream>
#include <functional>
#include <limits>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>

namespace tower {

enum class NamespaceDurability { durable, periodic, async };

inline View durability_name(NamespaceDurability d) noexcept {
    switch (d) {
    case NamespaceDurability::durable:
        return "durable";
    case NamespaceDurability::periodic:
        return "periodic";
    case NamespaceDurability::async:
        return "async";
    }
    return "durable";
}

struct NamespacePolicy {
    std::string name;
    NamespaceDurability durability = NamespaceDurability::durable;
    uint64_t flush_interval_ms = 0;
    uint64_t default_ttl_ms = 0;
};

class NamespaceTable {
  public:
    using Map = std::map<std::string, NamespacePolicy, std::less<>>;

    static NamespaceTable parse(View text) {
        NamespaceTable table;
        NamespacePolicy* current = nullptr;
        bool seen_durability = false;
        bool seen_flush = false;
        bool seen_ttl = false;

        size_t pos = 0;
        size_t line_no = 0;
        while (pos <= text.size()) {
            ++line_no;
            const size_t nl = text.find('\n', pos);
            View raw_line = nl == View::npos ? text.substr(pos) : text.substr(pos, nl - pos);
            if (!raw_line.empty() && raw_line.back() == '\r')
                raw_line.remove_suffix(1);

            const View line = trim(strip_comment(raw_line));
            if (!line.empty()) {
                if (line.front() == '[') {
                    if (line.size() < 2 || line.back() != ']')
                        fail(line_no, "malformed section header");
                    const View inner = trim(line.substr(1, line.size() - 2));
                    constexpr View prefix = "namespace.";
                    if (!inner.starts_with(prefix))
                        fail(line_no, "expected [namespace.<name>] section");
                    const View ns_name = inner.substr(prefix.size());
                    if (!valid_name(ns_name))
                        fail(line_no, "invalid namespace name");
                    auto [it, inserted] =
                        table.policies_.emplace(std::string(ns_name), NamespacePolicy{std::string(ns_name)});
                    if (!inserted)
                        fail(line_no, "duplicate namespace '" + std::string(ns_name) + "'");
                    current = &it->second;
                    seen_durability = false;
                    seen_flush = false;
                    seen_ttl = false;
                } else {
                    if (!current)
                        fail(line_no, "key-value assignment outside [namespace.<name>] section");
                    const size_t eq = line.find('=');
                    if (eq == View::npos)
                        fail(line_no, "expected 'key = value'");
                    const View key = trim(line.substr(0, eq));
                    const View val = trim(line.substr(eq + 1));
                    if (key.empty() || val.empty())
                        fail(line_no, "empty key or value");

                    if (key == "durability") {
                        if (seen_durability)
                            fail(line_no, "duplicate key 'durability'");
                        const std::string s = parse_string(val, line_no);
                        if (s == "durable")
                            current->durability = NamespaceDurability::durable;
                        else if (s == "periodic")
                            current->durability = NamespaceDurability::periodic;
                        else if (s == "async")
                            current->durability = NamespaceDurability::async;
                        else
                            fail(line_no, "invalid durability '" + s + "'");
                        seen_durability = true;
                    } else if (key == "flush_interval_ms") {
                        if (seen_flush)
                            fail(line_no, "duplicate key 'flush_interval_ms'");
                        current->flush_interval_ms = parse_positive_u64(val, line_no);
                        seen_flush = true;
                    } else if (key == "default_ttl") {
                        if (seen_ttl)
                            fail(line_no, "duplicate key 'default_ttl'");
                        const std::string s = parse_string(val, line_no);
                        current->default_ttl_ms = parse_duration_ms(s, line_no);
                        seen_ttl = true;
                    } else {
                        fail(line_no, "unknown key '" + std::string(key) + "'");
                    }
                }
            }

            if (nl == View::npos)
                break;
            pos = nl + 1;
        }
        return table;
    }

    static NamespaceTable load_file(const std::string& path) {
        std::ifstream in(path, std::ios::binary);
        if (!in)
            throw std::runtime_error("cannot open namespace config: " + path);
        std::ostringstream buf;
        buf << in.rdbuf();
        if (!in.eof() && in.fail())
            throw std::runtime_error("failed reading namespace config: " + path);
        return parse(buf.str());
    }

    const NamespacePolicy* match(View key) const noexcept {
        if (policies_.empty())
            return nullptr;
        const size_t colon = key.find(':');
        if (colon == View::npos || colon == 0)
            return nullptr;
        const auto it = policies_.find(key.substr(0, colon));
        return it == policies_.end() ? nullptr : &it->second;
    }

    const NamespacePolicy* find(View name) const noexcept {
        const auto it = policies_.find(name);
        return it == policies_.end() ? nullptr : &it->second;
    }

    bool empty() const noexcept { return policies_.empty(); }
    size_t size() const noexcept { return policies_.size(); }
    const Map& entries() const noexcept { return policies_; }

    std::string info_summary() const {
        std::string out = "namespaces:" + std::to_string(policies_.size()) + "\r\n";
        for (const auto& [name, p] : policies_) {
            out += "namespace_" + name + ":durability=" + std::string(durability_name(p.durability)) +
                   ",flush_interval_ms=" + std::to_string(p.flush_interval_ms) +
                   ",default_ttl_ms=" + std::to_string(p.default_ttl_ms) + "\r\n";
        }
        return out;
    }

  private:
    Map policies_;

    [[noreturn]] static void fail(size_t line_no, const std::string& msg) {
        throw std::invalid_argument("line " + std::to_string(line_no) + ": " + msg);
    }

    static View trim(View s) noexcept {
        while (!s.empty() && (s.front() == ' ' || s.front() == '\t'))
            s.remove_prefix(1);
        while (!s.empty() && (s.back() == ' ' || s.back() == '\t'))
            s.remove_suffix(1);
        return s;
    }

    static View strip_comment(View s) noexcept {
        bool in_double = false;
        bool in_single = false;
        bool escaped = false;
        for (size_t i = 0; i < s.size(); ++i) {
            const char c = s[i];
            if (in_double) {
                if (escaped) {
                    escaped = false;
                } else if (c == '\\') {
                    escaped = true;
                } else if (c == '"') {
                    in_double = false;
                }
            } else if (in_single) {
                if (c == '\'')
                    in_single = false;
            } else if (c == '"') {
                in_double = true;
            } else if (c == '\'') {
                in_single = true;
            } else if (c == '#') {
                return s.substr(0, i);
            }
        }
        return s;
    }

    static bool valid_name(View name) noexcept {
        if (name.empty() || name.size() > 64)
            return false;
        auto is_first = [](char c) {
            return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
                   c == '_';
        };
        if (!is_first(name.front()))
            return false;
        for (char c : name) {
            if (!is_first(c) && c != '-')
                return false;
        }
        return true;
    }

    static std::string parse_string(View raw, size_t line_no) {
        if (raw.size() < 2)
            fail(line_no, "expected quoted string");
        if (raw.front() == '"') {
            std::string out;
            out.reserve(raw.size() - 2);
            bool escaped = false;
            for (size_t i = 1; i < raw.size(); ++i) {
                const char c = raw[i];
                if (escaped) {
                    if (c == '"' || c == '\\')
                        out.push_back(c);
                    else if (c == 'n')
                        out.push_back('\n');
                    else if (c == 'r')
                        out.push_back('\r');
                    else if (c == 't')
                        out.push_back('\t');
                    else
                        fail(line_no, "invalid escape sequence in string");
                    escaped = false;
                } else if (c == '\\') {
                    escaped = true;
                } else if (c == '"') {
                    if (i + 1 != raw.size())
                        fail(line_no, "unexpected trailing characters after string");
                    return out;
                } else {
                    out.push_back(c);
                }
            }
            fail(line_no, "unterminated double-quoted string");
        }
        if (raw.front() == '\'') {
            const size_t end = raw.find('\'', 1);
            if (end == View::npos)
                fail(line_no, "unterminated single-quoted string");
            if (end + 1 != raw.size())
                fail(line_no, "unexpected trailing characters after string");
            return std::string(raw.substr(1, end - 1));
        }
        fail(line_no, "expected quoted string");
    }

    static uint64_t parse_positive_u64(View raw, size_t line_no) {
        if (raw.empty() || raw.front() < '0' || raw.front() > '9')
            fail(line_no, "expected positive integer");
        if (raw.size() > 1 && raw.front() == '0')
            fail(line_no, "leading zeros not allowed in integer");
        uint64_t v = 0;
        const auto end = raw.data() + raw.size();
        const auto r = std::from_chars(raw.data(), end, v);
        if (r.ec != std::errc{} || r.ptr != end || v == 0 ||
            v > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))
            fail(line_no, "integer must be positive and within 64-bit signed range");
        return v;
    }

    static uint64_t parse_duration_ms(View s, size_t line_no) {
        uint64_t mult = 0;
        size_t suffix_len = 0;
        if (s.ends_with("ms")) {
            mult = 1;
            suffix_len = 2;
        } else if (s.ends_with("s")) {
            mult = 1000;
            suffix_len = 1;
        } else if (s.ends_with("m")) {
            mult = 60ULL * 1000ULL;
            suffix_len = 1;
        } else if (s.ends_with("h")) {
            mult = 3600ULL * 1000ULL;
            suffix_len = 1;
        } else if (s.ends_with("d")) {
            mult = 86400ULL * 1000ULL;
            suffix_len = 1;
        } else {
            fail(line_no, "duration must end with ms, s, m, h, or d");
        }
        const View digits = s.substr(0, s.size() - suffix_len);
        const uint64_t count = parse_positive_u64(digits, line_no);
        if (count > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) / mult)
            fail(line_no, "duration overflows 64-bit millisecond range");
        return count * mult;
    }
};

} // namespace tower
