#ifndef REDIS_DATABASE_H
#define REDIS_DATABASE_H

#include <chrono>
#include <cstddef>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

enum class DbStatus {
    Ok,
    NotFound,
    WrongType,
    OutOfRange
};

class RedisDatabase {
public:
    static RedisDatabase& getInstance();

    RedisDatabase(const RedisDatabase&) = delete;
    RedisDatabase& operator=(const RedisDatabase&) = delete;
    RedisDatabase(RedisDatabase&&) = delete;
    RedisDatabase& operator=(RedisDatabase&&) = delete;

    // Persistence
    bool dump(const std::string& filename);
    bool load(const std::string& filename);

    // Common
    void flushAll();

    // Key/Value operations
    void set(const std::string& key, const std::string& value);
    DbStatus get(const std::string& key, std::string& value);
    std::vector<std::string> keys(const std::string& pattern = "*");
    std::string type(const std::string& key);
    bool del(const std::string& key);
    bool expire(const std::string& key, long long seconds);
    bool rename(const std::string& oldKey, const std::string& newKey);

    // List operations
    DbStatus lget(const std::string& key, std::vector<std::string>& out);
    DbStatus llen(const std::string& key, std::size_t& out);
    DbStatus lpush(const std::string& key, const std::vector<std::string>& values, std::size_t& newLen);
    DbStatus rpush(const std::string& key, const std::vector<std::string>& values, std::size_t& newLen);
    DbStatus lpop(const std::string& key, std::string& value);
    DbStatus rpop(const std::string& key, std::string& value);
    DbStatus lrem(const std::string& key, long long count, const std::string& value, long long& removed);
    DbStatus lindex(const std::string& key, long long index, std::string& value);
    DbStatus lset(const std::string& key, long long index, const std::string& value);

    // Hash operations
    DbStatus hset(const std::string& key,
                  const std::vector<std::pair<std::string, std::string>>& fieldValues,
                  long long& addedCount);
    DbStatus hmset(const std::string& key,
                   const std::vector<std::pair<std::string, std::string>>& fieldValues);
    DbStatus hget(const std::string& key, const std::string& field, std::string& value);
    DbStatus hexists(const std::string& key, const std::string& field, bool& exists);
    DbStatus hdel(const std::string& key, const std::vector<std::string>& fields, long long& deletedCount);
    DbStatus hlen(const std::string& key, std::size_t& out);
    DbStatus hkeys(const std::string& key, std::vector<std::string>& out);
    DbStatus hvals(const std::string& key, std::vector<std::string>& out);
    DbStatus hgetall(const std::string& key,
                     std::vector<std::pair<std::string, std::string>>& out);

private:
    RedisDatabase() = default;
    ~RedisDatabase() = default;

    enum class KeyType {
        None,
        String,
        List,
        Hash
    };

    bool isExpiredLocked(const std::string& key);
    void purgeExpiredLocked();
    bool deleteKeyLocked(const std::string& key);
    KeyType getTypeLocked(const std::string& key);

    std::mutex db_mutex;
    std::mutex persist_mutex;

    std::unordered_map<std::string, std::string> kv_store;
    std::unordered_map<std::string, std::vector<std::string>> list_store;
    std::unordered_map<std::string, std::unordered_map<std::string, std::string>> hash_store;
    std::unordered_map<std::string, std::chrono::steady_clock::time_point> expiry_map;
};

#endif