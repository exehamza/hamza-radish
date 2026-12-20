#include "RedisDatabase.h"

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <limits>
#include <sstream>

namespace {

constexpr std::size_t MAX_RDB_STRING_LEN = 64ULL * 1024ULL * 1024ULL;
constexpr long long MAX_EXPIRE_SECONDS = 3153600000LL; // 100 years

bool matchGlob(const std::string& pattern, const std::string& text) {
    std::size_t p = 0;
    std::size_t t = 0;
    std::size_t starIdx = std::string::npos;
    std::size_t matchIdx = 0;

    while (t < text.size()) {
        if (p < pattern.size() && pattern[p] == '*') {
            starIdx = p++;
            matchIdx = t;
        } else if (p < pattern.size() && pattern[p] == '?') {
            ++p;
            ++t;
        } else if (p < pattern.size() && pattern[p] == '\\' && p + 1 < pattern.size()) {
            if (pattern[p + 1] == text[t]) {
                p += 2;
                ++t;
            } else if (starIdx != std::string::npos) {
                p = starIdx + 1;
                t = ++matchIdx;
            } else {
                return false;
            }
        } else if (p < pattern.size() && pattern[p] == '[') {
            std::size_t q = p + 1;
            bool negate = false;
            if (q < pattern.size() && (pattern[q] == '^' || pattern[q] == '!')) {
                negate = true;
                ++q;
            }
            bool matched = false;
            bool closed = false;
            while (q < pattern.size()) {
                if (pattern[q] == ']') {
                    closed = true;
                    break;
                }
                char start = pattern[q];
                if (start == '\\' && q + 1 < pattern.size()) {
                    start = pattern[++q];
                }
                if (q + 2 < pattern.size() && pattern[q + 1] == '-' && pattern[q + 2] != ']') {
                    char end = pattern[q + 2];
                    q += 3;
                    if (end == '\\' && q < pattern.size()) {
                        end = pattern[q++];
                    }
                    if (static_cast<unsigned char>(text[t]) >= static_cast<unsigned char>(start) &&
                        static_cast<unsigned char>(text[t]) <= static_cast<unsigned char>(end)) {
                        matched = true;
                    }
                } else {
                    if (text[t] == start) {
                        matched = true;
                    }
                    ++q;
                }
            }
            if (!closed) {
                if (text[t] == '[') {
                    ++p;
                    ++t;
                } else if (starIdx != std::string::npos) {
                    p = starIdx + 1;
                    t = ++matchIdx;
                } else {
                    return false;
                }
            } else if (matched != negate) {
                p = q + 1;
                ++t;
            } else if (starIdx != std::string::npos) {
                p = starIdx + 1;
                t = ++matchIdx;
            } else {
                return false;
            }
        } else if (p < pattern.size() && pattern[p] == text[t]) {
            ++p;
            ++t;
        } else if (starIdx != std::string::npos) {
            p = starIdx + 1;
            t = ++matchIdx;
        } else {
            return false;
        }
    }

    while (p < pattern.size() && pattern[p] == '*') {
        ++p;
    }
    return p == pattern.size();
}

bool writeLengthPrefixedString(std::ostream& out, const std::string& s) {
    out << s.size() << '\n';
    if (!s.empty()) {
        out.write(s.data(), static_cast<std::streamsize>(s.size()));
    }
    out.put('\n');
    return out.good();
}

bool readLineStrict(std::istream& in, std::string& line) {
    if (!std::getline(in, line)) return false;
    if (!line.empty() && line.back() == '\r') line.pop_back();
    return true;
}

bool readLengthPrefixedString(std::istream& in, std::string& out) {
    std::string lenLine;
    if (!readLineStrict(in, lenLine) || lenLine.empty()) return false;
    std::size_t len = 0;
    for (char c : lenLine) {
        if (c < '0' || c > '9') return false;
        std::size_t digit = static_cast<std::size_t>(c - '0');
        if (len > (MAX_RDB_STRING_LEN - digit) / 10) return false;
        len = len * 10 + digit;
    }
    out.assign(len, '\0');
    if (len > 0) {
        in.read(&out[0], static_cast<std::streamsize>(len));
        if (in.gcount() != static_cast<std::streamsize>(len)) return false;
    }
    char nl = '\0';
    if (!in.get(nl) || nl != '\n') return false;
    return true;
}

bool readSizeLine(std::istream& in, std::size_t& out) {
    std::string line;
    if (!readLineStrict(in, line) || line.empty()) return false;
    std::size_t val = 0;
    for (char c : line) {
        if (c < '0' || c > '9') return false;
        std::size_t digit = static_cast<std::size_t>(c - '0');
        if (val > (std::numeric_limits<std::size_t>::max() - digit) / 10) return false;
        val = val * 10 + digit;
    }
    out = val;
    return true;
}

bool readInt64Line(std::istream& in, long long& out) {
    std::string line;
    if (!readLineStrict(in, line) || line.empty()) return false;
    std::istringstream iss(line);
    long long val = 0;
    if (!(iss >> val) || !iss.eof()) return false;
    out = val;
    return true;
}

} // namespace

RedisDatabase& RedisDatabase::getInstance() {
    static RedisDatabase instance;
    return instance;
}

bool RedisDatabase::isExpiredLocked(const std::string& key) {
    auto it = expiry_map.find(key);
    if (it == expiry_map.end()) return false;
    if (std::chrono::steady_clock::now() >= it->second) {
        kv_store.erase(key);
        list_store.erase(key);
        hash_store.erase(key);
        expiry_map.erase(it);
        return true;
    }
    return false;
}

void RedisDatabase::purgeExpiredLocked() {
    auto now = std::chrono::steady_clock::now();
    for (auto it = expiry_map.begin(); it != expiry_map.end();) {
        if (now >= it->second) {
            kv_store.erase(it->first);
            list_store.erase(it->first);
            hash_store.erase(it->first);
            it = expiry_map.erase(it);
        } else {
            ++it;
        }
    }
}

bool RedisDatabase::deleteKeyLocked(const std::string& key) {
    bool deleted = false;
    deleted |= (kv_store.erase(key) > 0);
    deleted |= (list_store.erase(key) > 0);
    deleted |= (hash_store.erase(key) > 0);
    expiry_map.erase(key);
    return deleted;
}

RedisDatabase::KeyType RedisDatabase::getTypeLocked(const std::string& key) {
    if (isExpiredLocked(key)) return KeyType::None;
    if (kv_store.find(key) != kv_store.end()) return KeyType::String;
    if (list_store.find(key) != list_store.end()) return KeyType::List;
    if (hash_store.find(key) != hash_store.end()) return KeyType::Hash;
    return KeyType::None;
}

bool RedisDatabase::dump(const std::string& filename) {
    std::unordered_map<std::string, std::string> kvSnap;
    std::unordered_map<std::string, std::vector<std::string>> listSnap;
    std::unordered_map<std::string, std::unordered_map<std::string, std::string>> hashSnap;
    std::vector<std::pair<std::string, long long>> expirySnap;

    {
        std::lock_guard<std::mutex> lock(db_mutex);
        purgeExpiredLocked();
        kvSnap = kv_store;
        listSnap = list_store;
        hashSnap = hash_store;

        auto steadyNow = std::chrono::steady_clock::now();
        auto sysNowMs = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

        expirySnap.reserve(expiry_map.size());
        for (const auto& [k, tp] : expiry_map) {
            auto remainMs = std::chrono::duration_cast<std::chrono::milliseconds>(tp - steadyNow).count();
            if (remainMs > 0) {
                expirySnap.emplace_back(k, sysNowMs + remainMs);
            }
        }
    }

    std::lock_guard<std::mutex> persistLock(persist_mutex);
    std::string tmpFile = filename + ".tmp";
    std::ofstream ofs(tmpFile, std::ios::binary | std::ios::trunc);
    if (!ofs.is_open()) return false;

    ofs << "MYRDB1\n";
    for (const auto& [k, v] : kvSnap) {
        ofs << "K\n";
        if (!writeLengthPrefixedString(ofs, k) || !writeLengthPrefixedString(ofs, v)) {
            ofs.close();
            std::remove(tmpFile.c_str());
            return false;
        }
    }
    for (const auto& [k, vec] : listSnap) {
        ofs << "L\n";
        if (!writeLengthPrefixedString(ofs, k)) {
            ofs.close();
            std::remove(tmpFile.c_str());
            return false;
        }
        ofs << vec.size() << '\n';
        for (const auto& elem : vec) {
            if (!writeLengthPrefixedString(ofs, elem)) {
                ofs.close();
                std::remove(tmpFile.c_str());
                return false;
            }
        }
    }
    for (const auto& [k, fields] : hashSnap) {
        ofs << "H\n";
        if (!writeLengthPrefixedString(ofs, k)) {
            ofs.close();
            std::remove(tmpFile.c_str());
            return false;
        }
        ofs << fields.size() << '\n';
        for (const auto& [f, v] : fields) {
            if (!writeLengthPrefixedString(ofs, f) || !writeLengthPrefixedString(ofs, v)) {
                ofs.close();
                std::remove(tmpFile.c_str());
                return false;
            }
        }
    }
    for (const auto& [k, expireUnixMs] : expirySnap) {
        ofs << "E\n";
        if (!writeLengthPrefixedString(ofs, k)) {
            ofs.close();
            std::remove(tmpFile.c_str());
            return false;
        }
        ofs << expireUnixMs << '\n';
    }
    ofs << "END\n";
    ofs.flush();
    if (!ofs.good()) {
        ofs.close();
        std::remove(tmpFile.c_str());
        return false;
    }
    ofs.close();

    if (std::rename(tmpFile.c_str(), filename.c_str()) != 0) {
        std::remove(tmpFile.c_str());
        return false;
    }
    return true;
}

bool RedisDatabase::load(const std::string& filename) {
    std::lock_guard<std::mutex> persistLock(persist_mutex);
    std::ifstream ifs(filename, std::ios::binary);
    if (!ifs.is_open()) return false;

    std::string header;
    if (!readLineStrict(ifs, header) || header != "MYRDB1") return false;

    std::unordered_map<std::string, std::string> newKv;
    std::unordered_map<std::string, std::vector<std::string>> newList;
    std::unordered_map<std::string, std::unordered_map<std::string, std::string>> newHash;
    std::vector<std::pair<std::string, long long>> newExpiry;

    std::string tag;
    bool sawEnd = false;
    while (readLineStrict(ifs, tag)) {
        if (tag == "K") {
            std::string k, v;
            if (!readLengthPrefixedString(ifs, k) || !readLengthPrefixedString(ifs, v)) return false;
            newList.erase(k);
            newHash.erase(k);
            newKv[std::move(k)] = std::move(v);
        } else if (tag == "L") {
            std::string k;
            std::size_t count = 0;
            if (!readLengthPrefixedString(ifs, k) || !readSizeLine(ifs, count)) return false;
            std::vector<std::string> vec;
            vec.reserve(count);
            for (std::size_t i = 0; i < count; ++i) {
                std::string elem;
                if (!readLengthPrefixedString(ifs, elem)) return false;
                vec.push_back(std::move(elem));
            }
            if (!vec.empty()) {
                newKv.erase(k);
                newHash.erase(k);
                newList[std::move(k)] = std::move(vec);
            }
        } else if (tag == "H") {
            std::string k;
            std::size_t count = 0;
            if (!readLengthPrefixedString(ifs, k) || !readSizeLine(ifs, count)) return false;
            std::unordered_map<std::string, std::string> fields;
            fields.reserve(count);
            for (std::size_t i = 0; i < count; ++i) {
                std::string f, v;
                if (!readLengthPrefixedString(ifs, f) || !readLengthPrefixedString(ifs, v)) return false;
                fields[std::move(f)] = std::move(v);
            }
            if (!fields.empty()) {
                newKv.erase(k);
                newList.erase(k);
                newHash[std::move(k)] = std::move(fields);
            }
        } else if (tag == "E") {
            std::string k;
            long long unixMs = 0;
            if (!readLengthPrefixedString(ifs, k) || !readInt64Line(ifs, unixMs)) return false;
            newExpiry.emplace_back(std::move(k), unixMs);
        } else if (tag == "END") {
            sawEnd = true;
            break;
        } else {
            return false;
        }
    }

    if (!sawEnd) return false;

    auto sysNowMs = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    auto steadyNow = std::chrono::steady_clock::now();

    std::unordered_map<std::string, std::chrono::steady_clock::time_point> resolvedExpiry;
    for (const auto& [k, expireUnixMs] : newExpiry) {
        bool exists = (newKv.find(k) != newKv.end()) ||
                      (newList.find(k) != newList.end()) ||
                      (newHash.find(k) != newHash.end());
        if (!exists) continue;
        long long remainMs = expireUnixMs - sysNowMs;
        if (remainMs <= 0) {
            newKv.erase(k);
            newList.erase(k);
            newHash.erase(k);
        } else {
            resolvedExpiry[k] = steadyNow + std::chrono::milliseconds(remainMs);
        }
    }

    std::lock_guard<std::mutex> lock(db_mutex);
    kv_store = std::move(newKv);
    list_store = std::move(newList);
    hash_store = std::move(newHash);
    expiry_map = std::move(resolvedExpiry);
    return true;
}

void RedisDatabase::flushAll() {
    std::lock_guard<std::mutex> lock(db_mutex);
    kv_store.clear();
    list_store.clear();
    hash_store.clear();
    expiry_map.clear();
}

void RedisDatabase::set(const std::string& key, const std::string& value) {
    std::lock_guard<std::mutex> lock(db_mutex);
    list_store.erase(key);
    hash_store.erase(key);
    expiry_map.erase(key);
    kv_store[key] = value;
}

DbStatus RedisDatabase::get(const std::string& key, std::string& value) {
    std::lock_guard<std::mutex> lock(db_mutex);
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) return DbStatus::NotFound;
    if (t != KeyType::String) return DbStatus::WrongType;
    value = kv_store[key];
    return DbStatus::Ok;
}

std::vector<std::string> RedisDatabase::keys(const std::string& pattern) {
    std::lock_guard<std::mutex> lock(db_mutex);
    purgeExpiredLocked();
    std::vector<std::string> result;
    for (const auto& [k, _] : kv_store) {
        if (matchGlob(pattern, k)) result.push_back(k);
    }
    for (const auto& [k, _] : list_store) {
        if (matchGlob(pattern, k)) result.push_back(k);
    }
    for (const auto& [k, _] : hash_store) {
        if (matchGlob(pattern, k)) result.push_back(k);
    }
    return result;
}

std::string RedisDatabase::type(const std::string& key) {
    std::lock_guard<std::mutex> lock(db_mutex);
    switch (getTypeLocked(key)) {
        case KeyType::String: return "string";
        case KeyType::List:   return "list";
        case KeyType::Hash:   return "hash";
        default:              return "none";
    }
}

bool RedisDatabase::del(const std::string& key) {
    std::lock_guard<std::mutex> lock(db_mutex);
    if (isExpiredLocked(key)) return false;
    return deleteKeyLocked(key);
}

bool RedisDatabase::expire(const std::string& key, long long seconds) {
    std::lock_guard<std::mutex> lock(db_mutex);
    if (getTypeLocked(key) == KeyType::None) return false;
    if (seconds <= 0) {
        deleteKeyLocked(key);
        return true;
    }
    long long clamped = std::min(seconds, MAX_EXPIRE_SECONDS);
    expiry_map[key] = std::chrono::steady_clock::now() + std::chrono::seconds(clamped);
    return true;
}

bool RedisDatabase::rename(const std::string& oldKey, const std::string& newKey) {
    std::lock_guard<std::mutex> lock(db_mutex);
    KeyType t = getTypeLocked(oldKey);
    if (t == KeyType::None) return false;
    if (oldKey == newKey) return true;

    deleteKeyLocked(newKey);
    if (t == KeyType::String) {
        kv_store[newKey] = std::move(kv_store[oldKey]);
        kv_store.erase(oldKey);
    } else if (t == KeyType::List) {
        list_store[newKey] = std::move(list_store[oldKey]);
        list_store.erase(oldKey);
    } else if (t == KeyType::Hash) {
        hash_store[newKey] = std::move(hash_store[oldKey]);
        hash_store.erase(oldKey);
    }

    auto expIt = expiry_map.find(oldKey);
    if (expIt != expiry_map.end()) {
        expiry_map[newKey] = expIt->second;
        expiry_map.erase(expIt);
    }
    return true;
}

DbStatus RedisDatabase::lget(const std::string& key, std::vector<std::string>& out) {
    std::lock_guard<std::mutex> lock(db_mutex);
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) {
        out.clear();
        return DbStatus::Ok;
    }
    if (t != KeyType::List) return DbStatus::WrongType;
    out = list_store[key];
    return DbStatus::Ok;
}

DbStatus RedisDatabase::llen(const std::string& key, std::size_t& out) {
    std::lock_guard<std::mutex> lock(db_mutex);
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) {
        out = 0;
        return DbStatus::Ok;
    }
    if (t != KeyType::List) return DbStatus::WrongType;
    out = list_store[key].size();
    return DbStatus::Ok;
}

DbStatus RedisDatabase::lpush(const std::string& key, const std::vector<std::string>& values, std::size_t& newLen) {
    std::lock_guard<std::mutex> lock(db_mutex);
    KeyType t = getTypeLocked(key);
    if (t != KeyType::None && t != KeyType::List) return DbStatus::WrongType;
    auto& vec = list_store[key];
    vec.reserve(vec.size() + values.size());
    // Match Redis order: LPUSH k a b inserts a then b at the head -> [b, a, ...]
    vec.insert(vec.begin(), values.rbegin(), values.rend());
    newLen = vec.size();
    return DbStatus::Ok;
}

DbStatus RedisDatabase::rpush(const std::string& key, const std::vector<std::string>& values, std::size_t& newLen) {
    std::lock_guard<std::mutex> lock(db_mutex);
    KeyType t = getTypeLocked(key);
    if (t != KeyType::None && t != KeyType::List) return DbStatus::WrongType;
    auto& vec = list_store[key];
    vec.reserve(vec.size() + values.size());
    vec.insert(vec.end(), values.begin(), values.end());
    newLen = vec.size();
    return DbStatus::Ok;
}

DbStatus RedisDatabase::lpop(const std::string& key, std::string& value) {
    std::lock_guard<std::mutex> lock(db_mutex);
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) return DbStatus::NotFound;
    if (t != KeyType::List) return DbStatus::WrongType;
    auto& vec = list_store[key];
    if (vec.empty()) {
        list_store.erase(key);
        expiry_map.erase(key);
        return DbStatus::NotFound;
    }
    value = std::move(vec.front());
    vec.erase(vec.begin());
    if (vec.empty()) {
        list_store.erase(key);
        expiry_map.erase(key);
    }
    return DbStatus::Ok;
}

DbStatus RedisDatabase::rpop(const std::string& key, std::string& value) {
    std::lock_guard<std::mutex> lock(db_mutex);
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) return DbStatus::NotFound;
    if (t != KeyType::List) return DbStatus::WrongType;
    auto& vec = list_store[key];
    if (vec.empty()) {
        list_store.erase(key);
        expiry_map.erase(key);
        return DbStatus::NotFound;
    }
    value = std::move(vec.back());
    vec.pop_back();
    if (vec.empty()) {
        list_store.erase(key);
        expiry_map.erase(key);
    }
    return DbStatus::Ok;
}

DbStatus RedisDatabase::lrem(const std::string& key, long long count, const std::string& value, long long& removed) {
    std::lock_guard<std::mutex> lock(db_mutex);
    removed = 0;
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) return DbStatus::Ok;
    if (t != KeyType::List) return DbStatus::WrongType;

    auto& vec = list_store[key];
    if (count == 0) {
        auto newEnd = std::remove(vec.begin(), vec.end(), value);
        removed = static_cast<long long>(std::distance(newEnd, vec.end()));
        vec.erase(newEnd, vec.end());
    } else if (count > 0) {
        unsigned long long limit = static_cast<unsigned long long>(count);
        std::vector<std::string> kept;
        kept.reserve(vec.size());
        for (auto& elem : vec) {
            if (limit > 0 && elem == value) {
                --limit;
                ++removed;
            } else {
                kept.push_back(std::move(elem));
            }
        }
        vec = std::move(kept);
    } else {
        unsigned long long limit = static_cast<unsigned long long>(-(count + 1)) + 1ULL;
        std::vector<std::string> kept;
        kept.reserve(vec.size());
        for (auto it = vec.rbegin(); it != vec.rend(); ++it) {
            if (limit > 0 && *it == value) {
                --limit;
                ++removed;
            } else {
                kept.push_back(std::move(*it));
            }
        }
        std::reverse(kept.begin(), kept.end());
        vec = std::move(kept);
    }

    if (vec.empty()) {
        list_store.erase(key);
        expiry_map.erase(key);
    }
    return DbStatus::Ok;
}

DbStatus RedisDatabase::lindex(const std::string& key, long long index, std::string& value) {
    std::lock_guard<std::mutex> lock(db_mutex);
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) return DbStatus::NotFound;
    if (t != KeyType::List) return DbStatus::WrongType;
    const auto& vec = list_store[key];
    long long n = static_cast<long long>(vec.size());
    if (index < -n || index >= n) return DbStatus::NotFound;
    std::size_t idx = static_cast<std::size_t>(index < 0 ? n + index : index);
    value = vec[idx];
    return DbStatus::Ok;
}

DbStatus RedisDatabase::lset(const std::string& key, long long index, const std::string& value) {
    std::lock_guard<std::mutex> lock(db_mutex);
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) return DbStatus::NotFound;
    if (t != KeyType::List) return DbStatus::WrongType;
    auto& vec = list_store[key];
    long long n = static_cast<long long>(vec.size());
    if (index < -n || index >= n) return DbStatus::OutOfRange;
    std::size_t idx = static_cast<std::size_t>(index < 0 ? n + index : index);
    vec[idx] = value;
    return DbStatus::Ok;
}

DbStatus RedisDatabase::hset(const std::string& key,
                             const std::vector<std::pair<std::string, std::string>>& fieldValues,
                             long long& addedCount) {
    std::lock_guard<std::mutex> lock(db_mutex);
    addedCount = 0;
    KeyType t = getTypeLocked(key);
    if (t != KeyType::None && t != KeyType::Hash) return DbStatus::WrongType;
    auto& fields = hash_store[key];
    for (const auto& [field, val] : fieldValues) {
        auto [it, inserted] = fields.insert_or_assign(field, val);
        if (inserted) ++addedCount;
    }
    return DbStatus::Ok;
}

DbStatus RedisDatabase::hmset(const std::string& key,
                              const std::vector<std::pair<std::string, std::string>>& fieldValues) {
    long long ignored = 0;
    return hset(key, fieldValues, ignored);
}

DbStatus RedisDatabase::hget(const std::string& key, const std::string& field, std::string& value) {
    std::lock_guard<std::mutex> lock(db_mutex);
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) return DbStatus::NotFound;
    if (t != KeyType::Hash) return DbStatus::WrongType;
    const auto& fields = hash_store[key];
    auto it = fields.find(field);
    if (it == fields.end()) return DbStatus::NotFound;
    value = it->second;
    return DbStatus::Ok;
}

DbStatus RedisDatabase::hexists(const std::string& key, const std::string& field, bool& exists) {
    std::lock_guard<std::mutex> lock(db_mutex);
    exists = false;
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) return DbStatus::Ok;
    if (t != KeyType::Hash) return DbStatus::WrongType;
    const auto& fields = hash_store[key];
    exists = (fields.find(field) != fields.end());
    return DbStatus::Ok;
}

DbStatus RedisDatabase::hdel(const std::string& key, const std::vector<std::string>& fieldsToDelete, long long& deletedCount) {
    std::lock_guard<std::mutex> lock(db_mutex);
    deletedCount = 0;
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) return DbStatus::Ok;
    if (t != KeyType::Hash) return DbStatus::WrongType;
    auto& fields = hash_store[key];
    for (const auto& f : fieldsToDelete) {
        deletedCount += static_cast<long long>(fields.erase(f));
    }
    if (fields.empty()) {
        hash_store.erase(key);
        expiry_map.erase(key);
    }
    return DbStatus::Ok;
}

DbStatus RedisDatabase::hlen(const std::string& key, std::size_t& out) {
    std::lock_guard<std::mutex> lock(db_mutex);
    out = 0;
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) return DbStatus::Ok;
    if (t != KeyType::Hash) return DbStatus::WrongType;
    out = hash_store[key].size();
    return DbStatus::Ok;
}

DbStatus RedisDatabase::hkeys(const std::string& key, std::vector<std::string>& out) {
    std::lock_guard<std::mutex> lock(db_mutex);
    out.clear();
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) return DbStatus::Ok;
    if (t != KeyType::Hash) return DbStatus::WrongType;
    const auto& fields = hash_store[key];
    out.reserve(fields.size());
    for (const auto& [f, _] : fields) out.push_back(f);
    return DbStatus::Ok;
}

DbStatus RedisDatabase::hvals(const std::string& key, std::vector<std::string>& out) {
    std::lock_guard<std::mutex> lock(db_mutex);
    out.clear();
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) return DbStatus::Ok;
    if (t != KeyType::Hash) return DbStatus::WrongType;
    const auto& fields = hash_store[key];
    out.reserve(fields.size());
    for (const auto& [_, v] : fields) out.push_back(v);
    return DbStatus::Ok;
}

DbStatus RedisDatabase::hgetall(const std::string& key,
                                std::vector<std::pair<std::string, std::string>>& out) {
    std::lock_guard<std::mutex> lock(db_mutex);
    out.clear();
    KeyType t = getTypeLocked(key);
    if (t == KeyType::None) return DbStatus::Ok;
    if (t != KeyType::Hash) return DbStatus::WrongType;
    const auto& fields = hash_store[key];
    out.reserve(fields.size());
    for (const auto& [f, v] : fields) out.emplace_back(f, v);
    return DbStatus::Ok;
}