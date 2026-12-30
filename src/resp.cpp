// SPDX-License-Identifier: BUSL-1.1
#include "resp.hpp"
#include <algorithm>
#include <atomic>
#include <bit>
#include <charconv>
#include <limits>
#include <optional>
namespace tower {
namespace {
constexpr char range[] = "-ERR value is not an integer or out of range\r\n";
std::atomic<const NamespaceTable*> g_default_namespaces{nullptr};

template <class T> bool number(View s, T& value) {
    auto end = s.data() + s.size();
    auto r = std::from_chars(s.data(), end, value);
    return r.ec == std::errc{} && r.ptr == end;
}
bool parse_version(View s, uint64_t& value) {
    if (s.empty() || s.front() < '0' || s.front() > '9')
        return false;
    if (s.size() > 1 && s.front() == '0')
        return false;
    return number(s, value);
}
// Invalid input is distinct from a valid immediate deletion. Check the
// signed seconds conversion even for negative values before deleting a key.
std::optional<uint64_t> expiry(View input, uint64_t now, bool seconds) {
    int64_t value;
    if (!number(input, value) || (input.size() > 1 && input.front() == '0') || input.starts_with("-0"))
        return std::nullopt;
    const int64_t scale = seconds ? 1000 : 1;
    if (value < INT64_MIN / scale)
        return std::nullopt;
    if (value <= 0)
        return 0;
    if (now > INT64_MAX || uint64_t(value) > (INT64_MAX - now) / uint64_t(scale))
        return std::nullopt;
    return now + uint64_t(value) * uint64_t(scale);
}
std::optional<uint64_t> namespace_default_deadline(const NamespaceTable* ns, View key, uint64_t now,
                                                   bool& overflowed) {
    overflowed = false;
    if (!ns)
        return std::nullopt;
    const auto* policy = ns->match(key);
    if (!policy || !policy->default_ttl_ms)
        return std::nullopt;
    if (now > static_cast<uint64_t>(INT64_MAX) ||
        policy->default_ttl_ms > static_cast<uint64_t>(INT64_MAX) - now) {
        overflowed = true;
        return std::nullopt;
    }
    return now + policy->default_ttl_ms;
}
uint64_t load_le64(const char* p) noexcept {
    uint64_t w = 0;
    for (unsigned i = 0; i < 8; ++i)
        w |= uint64_t(static_cast<unsigned char>(p[i])) << (8 * i);
    return w;
}
} // namespace

uint64_t record_version(View value, uint64_t expires) noexcept {
    // SipHash-2-4 with fixed domain-separated 128-bit key over
    // (expires, value.size(), value bytes). Depends solely on record content
    // and deadline, so it survives circular-log relocation and cold reopen.
    constexpr uint64_t k0 = 0x546f77657244422dULL; // "TowerDB-"
    constexpr uint64_t k1 = 0x5265635665723031ULL; // "RecVer01"
    uint64_t v0 = 0x736f6d6570736575ULL ^ k0;
    uint64_t v1 = 0x646f72616e646f6dULL ^ k1;
    uint64_t v2 = 0x6c7967656e657261ULL ^ k0;
    uint64_t v3 = 0x7465646279746573ULL ^ k1;

    auto sipround = [&] {
        v0 += v1;
        v1 = std::rotl(v1, 13);
        v1 ^= v0;
        v0 = std::rotl(v0, 32);
        v2 += v3;
        v3 = std::rotl(v3, 16);
        v3 ^= v2;
        v0 += v3;
        v3 = std::rotl(v3, 21);
        v3 ^= v0;
        v2 += v1;
        v1 = std::rotl(v1, 17);
        v1 ^= v2;
        v2 = std::rotl(v2, 32);
    };
    auto absorb = [&](uint64_t m) {
        v3 ^= m;
        sipround();
        sipround();
        v0 ^= m;
    };

    absorb(expires);
    absorb(static_cast<uint64_t>(value.size()));

    const size_t full_blocks = value.size() / 8;
    for (size_t i = 0; i < full_blocks; ++i)
        absorb(load_le64(value.data() + i * 8));

    const uint64_t total_len = 16ULL + value.size();
    uint64_t tail = (total_len & 0xffULL) << 56;
    const size_t rem = value.size() % 8;
    const char* tail_ptr = value.data() + full_blocks * 8;
    for (size_t i = 0; i < rem; ++i)
        tail |= uint64_t(static_cast<unsigned char>(tail_ptr[i])) << (8 * i);
    absorb(tail);

    v2 ^= 0xffULL;
    sipround();
    sipround();
    sipround();
    sipround();

    const uint64_t h = v0 ^ v1 ^ v2 ^ v3;
    return h ? h : 1ULL;
}

void set_default_namespaces(const NamespaceTable* namespaces) noexcept {
    g_default_namespaces.store(namespaces, std::memory_order_release);
}

const NamespaceTable* default_namespaces() noexcept {
    return g_default_namespaces.load(std::memory_order_acquire);
}

std::optional<uint64_t> timed_set_deadline(const Args& a, uint64_t now) {
    if (a.size() != 5 || a[0].size() != 3 || a[1].size() > 256 || a[2].size() > 8192 ||
        a[3].size() != 2 || upper(a[0]) != "SET")
        return {};
    auto unit = upper(a[3]);
    if (unit != "EX" && unit != "PX")
        return {};
    auto deadline = expiry(a[4], now, unit == "EX");
    return deadline && *deadline ? deadline : std::nullopt;
}

size_t parse(View s, Args& out) {
    size_t pos = 0;
    out.clear();
    auto length = [&](char prefix, size_t limit, size_t& n) {
        if (pos >= s.size())
            return false;
        if (s[pos++] != prefix)
            throw ProtocolError("expected RESP array of bulk strings");
        auto end = s.find("\r\n", pos);
        if (end == View::npos) {
            if (s.size() - pos > 16)
                throw ProtocolError("invalid length");
            return false;
        }
        if (!number(s.substr(pos, end - pos), n) || n > limit)
            throw ProtocolError("length limit");
        pos = end + 2;
        return true;
    };
    size_t count;
    if (!length('*', max_arguments, count))
        return 0;
    if (!count)
        throw ProtocolError("empty command");
    for (size_t i = 0; i < count; ++i) {
        size_t bytes;
        if (!length('$', 8192, bytes))
            return 0;
        if (pos + bytes + 2 > 65536)
            throw ProtocolError("frame exceeds 64 KiB");
        if (bytes + 2 > s.size() - pos)
            return 0;
        if (s.substr(pos + bytes, 2) != "\r\n")
            throw ProtocolError("bad terminator");
        out.emplace_back(s.substr(pos, bytes));
        pos += bytes + 2;
    }
    return pos;
}
std::string upper(View v) {
    std::string s(v);
    for (char& c : s)
        if (c >= 'a' && c <= 'z')
            c -= 32;
    return s;
}
void append_bulk(std::string& out, std::span<const View> pieces) {
    size_t bytes = 0;
    for (auto part : pieces)
        bytes += part.size();
    char digits[24];
    auto end = std::to_chars(digits, digits + sizeof(digits), bytes).ptr;
    out.reserve(out.size() + bytes + (end - digits) + 5);
    out += '$';
    out.append(digits, end);
    out += "\r\n";
    for (auto part : pieces)
        out += part;
    out += "\r\n";
}
std::string bulk(View s) {
    std::string out;
    append_bulk(out, {&s, 1});
    return out;
}
std::string integer(int64_t v) {
    return ":" + std::to_string(v) + "\r\n";
}

std::string lifetime(uint64_t expires, uint64_t now, bool seconds) {
    if (!expires)
        return integer(-1);
    if (expires <= now)
        return integer(-2);
    auto ms = expires - now;
    if (seconds)
        return integer(ms / 1000 + (ms % 1000 >= 500));
    return ms <= INT64_MAX ? integer(int64_t(ms)) : range;
}

std::string execute(Engine& db, const Args& a, uint64_t now, bool resp3,
                    const NamespaceTable* namespaces) {
    const NamespaceTable* ns = namespaces ? namespaces : default_namespaces();
    const auto op = upper(a.at(0));
    const auto n = a.size();
    const std::string nil = resp3 ? "_\r\n" : "$-1\r\n";
    const std::string syntax = "-ERR syntax error\r\n";
    if (op == "PING" && n <= 2)
        return n == 2 ? bulk(a[1]) : "+PONG\r\n";
    if (op == "SELECT" && n == 2 && a[1] == "0")
        return "+OK\r\n";
    if (op == "DBSIZE" && n == 1)
        return integer(db.size());
    if (op == "TOWER.COMMIT" && n == 1) {
        db.commit();
        return "+OK\r\n";
    }
    if (op == "TOWER.CHECKPOINT" && n == 1) {
        db.checkpoint();
        return "+QUEUED\r\n";
    }
    if (n < 2)
        return syntax;
    const auto& key = a[1];
    if (key.size() > 256)
        return "-ERR key exceeds 256 bytes\r\n";
    if (op == "MSET" || op == "MSETNX") {
        if (n < 3 || n % 2 == 0)
            return syntax;
        for (size_t i = 1; i < n; i += 2)
            if (a[i].size() > 256)
                return syntax;
        // Test the whole request against the same pre-command state. This
        // also lets the final occurrence of a repeated absent key win.
        const bool nx = op == "MSETNX";
        if (nx)
            for (size_t i = 1; i < n; i += 2)
                if (db.get(a[i], now))
                    return integer(0);
        std::vector<Record> changes;
        changes.reserve(n / 2);
        for (size_t i = 1; i < n; i += 2)
            changes.push_back({a[i], a[i + 1]});
        db.batch(std::move(changes));
        return nx ? integer(1) : "+OK\r\n";
    }
    if (op == "MGET" || op == mget_pttl || op == "EXISTS" || op == "DEL" || op == "UNLINK") {
        for (size_t i = 1; i < n; ++i)
            if (a[i].size() > 256)
                return syntax;
        if (op == "MGET" || op == mget_pttl) {
            // Bound synchronous verification to seven full values. Both fields
            // come from the same record and the same expiry snapshot.
            const bool paired = op == mget_pttl;
            if (paired && n - 1 > max_paired_keys)
                return syntax;
            std::string reply = "*" + std::to_string((n - 1) * (paired ? 2 : 1)) + "\r\n";
            std::vector<View> keys(a.begin() + 1, a.end());
            for (auto& r : db.multi_get(keys, now)) {
                reply += r ? bulk(r->value) : nil;
                if (paired)
                    reply += r ? lifetime(r->expires, now) : integer(-2);
            }
            return reply;
        }
        size_t count = 0;
        std::vector<Record> changes;
        for (size_t i = 1; i < n; ++i) {
            auto r = db.get(a[i], now);
            count += bool(r);
            if (r && op != "EXISTS") {
                if (std::find(a.begin() + 1, a.begin() + i, a[i]) == a.begin() + i)
                    changes.push_back({a[i], "", 0, true});
                else
                    --count;
            }
        }
        if (!changes.empty())
            db.batch(std::move(changes));
        return integer(count);
    }
    if (op == "SET" && n >= 3) {
        bool nx = false, xx = false, keepttl = false;
        uint64_t ttl = 0;
        for (size_t i = 3; i < n; ++i) {
            auto f = upper(a[i]);
            if (f == "NX" && !xx)
                nx = true;
            else if (f == "XX" && !nx)
                xx = true;
            else if (f == "KEEPTTL" && !ttl && !keepttl)
                keepttl = true;
            else if ((f == "EX" || f == "PX") && !ttl && !keepttl && i + 1 < n) {
                auto deadline = expiry(a[++i], now, f == "EX");
                if (!deadline || !*deadline)
                    return "-ERR invalid expire time in set\r\n";
                ttl = *deadline;
            } else
                return syntax;
        }
        std::optional<Record> existing;
        if (nx || xx || keepttl)
            existing = db.get(key, now);
        if ((nx || xx) && bool(existing) == nx)
            return nil;
        if (keepttl) {
            ttl = existing ? existing->expires : 0;
        } else if (!ttl) {
            bool overflowed = false;
            if (auto def = namespace_default_deadline(ns, key, now, overflowed))
                ttl = *def;
            else if (overflowed)
                return "-ERR invalid expire time in set\r\n";
        }
        db.put({key, a[2], ttl});
        return "+OK\r\n";
    }
    if (op == "INCRLIMIT") {
        if (n != 4 && n != 6)
            return syntax;
        int64_t delta = 0, limit = 0;
        if (!number(a[2], delta) || !number(a[3], limit))
            return range;
        if (delta <= 0 || limit <= 0)
            return "-ERR delta and limit must be positive integers\r\n";
        std::optional<uint64_t> explicit_deadline;
        if (n == 6) {
            auto unit = upper(a[4]);
            if (unit != "EX" && unit != "PX")
                return syntax;
            auto deadline = expiry(a[5], now, unit == "EX");
            if (!deadline || !*deadline)
                return "-ERR invalid expire time in incrlimit\r\n";
            explicit_deadline = *deadline;
        }
        auto r = db.get(key, now);
        int64_t cur = 0;
        if (r && (!number(r->value, cur) || std::to_string(cur) != r->value))
            return range;
        int64_t next = 0;
        if (__builtin_add_overflow(cur, delta, &next))
            return "-ERR increment or decrement would overflow\r\n";
        if (next <= limit) {
            uint64_t ttl = 0;
            if (explicit_deadline) {
                ttl = *explicit_deadline;
            } else if (r) {
                ttl = r->expires;
            } else {
                bool overflowed = false;
                if (auto def = namespace_default_deadline(ns, key, now, overflowed))
                    ttl = *def;
                else if (overflowed)
                    return "-ERR invalid expire time in incrlimit\r\n";
            }
            int64_t remaining = 0;
            if (__builtin_sub_overflow(limit, next, &remaining))
                return "-ERR increment or decrement would overflow\r\n";
            db.put({key, std::to_string(next), ttl});
            return "*3\r\n" + integer(1) + integer(next) + integer(remaining);
        }
        int64_t remaining = 0;
        if (cur < limit && __builtin_sub_overflow(limit, cur, &remaining))
            return "-ERR increment or decrement would overflow\r\n";
        return "*3\r\n" + integer(0) + integer(cur) + integer(remaining);
    }
    if (op == "TOUCHTTL") {
        if (n != 4)
            return syntax;
        auto unit = upper(a[2]);
        if (unit != "EX" && unit != "PX")
            return syntax;
        auto deadline = expiry(a[3], now, unit == "EX");
        if (!deadline || !*deadline)
            return "-ERR invalid expire time in touchttl\r\n";
        auto r = db.get(key, now);
        if (!r)
            return integer(0);
        r->expires = *deadline;
        db.put(*r);
        return integer(1);
    }
    if (op == "CAS") {
        if (n != 4 && n != 6)
            return syntax;
        uint64_t expected = 0;
        if (!parse_version(a[2], expected))
            return range;
        if (a[3].size() > 8192)
            return "-ERR value exceeds 8192 bytes\r\n";
        std::optional<uint64_t> explicit_deadline;
        if (n == 6) {
            auto unit = upper(a[4]);
            if (unit != "EX" && unit != "PX")
                return syntax;
            auto deadline = expiry(a[5], now, unit == "EX");
            if (!deadline || !*deadline)
                return "-ERR invalid expire time in cas\r\n";
            explicit_deadline = *deadline;
        }
        auto r = db.get(key, now);
        const uint64_t cur_ver = r ? record_version(r->value, r->expires) : 0;
        if (cur_ver != expected)
            return "*2\r\n" + integer(0) + bulk(std::to_string(cur_ver));
        uint64_t ttl = 0;
        if (explicit_deadline) {
            ttl = *explicit_deadline;
        } else if (r) {
            ttl = r->expires;
        } else {
            bool overflowed = false;
            if (auto def = namespace_default_deadline(ns, key, now, overflowed))
                ttl = *def;
            else if (overflowed)
                return "-ERR invalid expire time in cas\r\n";
        }
        db.put({key, a[3], ttl});
        const uint64_t new_ver = record_version(a[3], ttl);
        return "*2\r\n" + integer(1) + bulk(std::to_string(new_ver));
    }
    auto r = db.get(key, now);
    if (op == "GETMETA" && n == 2) {
        if (!r)
            return nil;
        int64_t pttl_ms = -1;
        if (r->expires) {
            const uint64_t rem = r->expires - now;
            if (rem > static_cast<uint64_t>(INT64_MAX))
                return range;
            pttl_ms = static_cast<int64_t>(rem);
        }
        const uint64_t ver = record_version(r->value, r->expires);
        return "*4\r\n" + bulk(r->value) + integer(pttl_ms) + bulk(std::to_string(ver)) +
               integer(static_cast<int64_t>(r->value.size()));
    }
    if ((op == "GET" || op == "GETDEL") && n == 2) {
        if (!r)
            return nil;
        if (op == "GETDEL")
            db.put({key, "", 0, true});
        return bulk(r->value);
    }
    if ((op == "TTL" || op == "PTTL") && n == 2)
        return r ? lifetime(r->expires, now, op == "TTL") : integer(-2);
    if (op == "PERSIST" && n == 2) {
        if (!r || !r->expires)
            return integer(0);
        r->expires = 0;
        db.put(*r);
        return integer(1);
    }
    if ((op == "EXPIRE" || op == "PEXPIRE") && n == 3) {
        auto deadline = expiry(a[2], now, op == "EXPIRE");
        if (!deadline)
            return range;
        if (!r)
            return integer(0);
        if (!*deadline)
            r->deleted = true;
        else
            r->expires = *deadline;
        db.put(*r);
        return integer(1);
    }
    if (((op == "INCR" || op == "DECR") && n == 2) ||
        ((op == "INCRBY" || op == "DECRBY") && n == 3)) {
        int64_t delta = 1, value = 0, result;
        if (n == 3 && !number(a[2], delta))
            return range;
        if (r && (!number(r->value, value) || std::to_string(value) != r->value))
            return range;
        if (op[0] == 'D' ? __builtin_sub_overflow(value, delta, &result)
                         : __builtin_add_overflow(value, delta, &result))
            return "-ERR increment or decrement would overflow\r\n";
        db.put({key, std::to_string(result), r ? r->expires : 0});
        return integer(result);
    }
    return "-ERR unsupported command or wrong argument count\r\n";
}
} // namespace tower
