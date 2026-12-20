#include "RedisCommandHandler.h"
#include "RedisDatabase.h"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <limits>
#include <utility>

namespace {

constexpr std::size_t MAX_RESP_ELEMENTS = 1024ULL * 1024ULL;
constexpr std::size_t MAX_BULK_LEN = 64ULL * 1024ULL * 1024ULL;
constexpr std::size_t MAX_INLINE_LEN = 64ULL * 1024ULL;

std::string simpleString(const std::string& s) {
    return "+" + s + "\r\n";
}

std::string errorReply(const std::string& msg) {
    return "-" + msg + "\r\n";
}

std::string integerReply(long long n) {
    return ":" + std::to_string(n) + "\r\n";
}

std::string bulkString(const std::string& s) {
    return "$" + std::to_string(s.size()) + "\r\n" + s + "\r\n";
}

std::string nullBulkString() {
    return "$-1\r\n";
}

std::string arrayReply(const std::vector<std::string>& items) {
    std::string res = "*" + std::to_string(items.size()) + "\r\n";
    for (const auto& item : items) {
        res += bulkString(item);
    }
    return res;
}

std::string wrongTypeError() {
    return errorReply("WRONGTYPE Operation against a key holding the wrong kind of value");
}

std::string wrongArityError(const std::string& cmdLower) {
    return errorReply("ERR wrong number of arguments for '" + cmdLower + "' command");
}

bool parseInt64(const std::string& s, long long& out) {
    if (s.empty()) return false;
    long long value = 0;
    const char* begin = s.data();
    const char* end = begin + s.size();
    auto [ptr, ec] = std::from_chars(begin, end, value);
    if (ec != std::errc{} || ptr != end) return false;
    out = value;
    return true;
}

bool parseSizeT(const std::string& s, std::size_t& out) {
    if (s.empty()) return false;
    std::size_t value = 0;
    const char* begin = s.data();
    const char* end = begin + s.size();
    auto [ptr, ec] = std::from_chars(begin, end, value);
    if (ec != std::errc{} || ptr != end) return false;
    out = value;
    return true;
}

std::string toUpper(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
    return s;
}

std::string toLower(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return s;
}

ParsedCommand parseInline(const std::string& buffer) {
    ParsedCommand result;
    std::size_t nl = buffer.find('\n');
    if (nl == std::string::npos) {
        if (buffer.size() > MAX_INLINE_LEN) {
            result.status = ParseStatus::Error;
            result.errorMessage = "ERR Protocol error: too big inline request";
        } else {
            result.status = ParseStatus::Incomplete;
        }
        return result;
    }
    if (nl > MAX_INLINE_LEN) {
        result.status = ParseStatus::Error;
        result.errorMessage = "ERR Protocol error: too big inline request";
        return result;
    }

    std::size_t end = (nl > 0 && buffer[nl - 1] == '\r') ? nl - 1 : nl;
    std::size_t i = 0;

    while (i < end) {
        while (i < end && (buffer[i] == ' ' || buffer[i] == '\t')) ++i;
        if (i >= end) break;

        std::string token;
        if (buffer[i] == '"' || buffer[i] == '\'') {
            char quote = buffer[i++];
            bool closed = false;
            while (i < end) {
                char c = buffer[i++];
                if (c == quote) {
                    closed = true;
                    break;
                }
                if (quote == '"' && c == '\\' && i < end) {
                    char esc = buffer[i++];
                    switch (esc) {
                        case 'n':  token.push_back('\n'); break;
                        case 'r':  token.push_back('\r'); break;
                        case 't':  token.push_back('\t'); break;
                        case '\\': token.push_back('\\'); break;
                        case '"':  token.push_back('"'); break;
                        default:   token.push_back(esc); break;
                    }
                } else {
                    token.push_back(c);
                }
            }
            if (!closed) {
                result.status = ParseStatus::Error;
                result.errorMessage = "ERR Protocol error: unbalanced quotes in request";
                return result;
            }
            if (i < end && buffer[i] != ' ' && buffer[i] != '\t') {
                result.status = ParseStatus::Error;
                result.errorMessage = "ERR Protocol error: unexpected character after closing quote";
                return result;
            }
        } else {
            while (i < end && buffer[i] != ' ' && buffer[i] != '\t') {
                token.push_back(buffer[i++]);
            }
        }
        result.tokens.push_back(std::move(token));
    }

    result.status = ParseStatus::Complete;
    result.bytesConsumed = nl + 1;
    return result;
}

} // namespace

RedisCommandHandler::RedisCommandHandler() = default;

// RESP array format example:
// *2\r\n$4\r\nPING\r\n$4\r\nTEST\r\n
ParsedCommand RedisCommandHandler::parseCommand(const std::string& buffer) {
    ParsedCommand result;
    if (buffer.empty()) {
        result.status = ParseStatus::Incomplete;
        return result;
    }

    if (buffer[0] != '*') {
        return parseInline(buffer);
    }

    std::size_t pos = 1;
    std::size_t crlf = buffer.find("\r\n", pos);
    if (crlf == std::string::npos) {
        if (buffer.size() > 64) {
            result.status = ParseStatus::Error;
            result.errorMessage = "ERR Protocol error: invalid multibulk length";
        } else {
            result.status = ParseStatus::Incomplete;
        }
        return result;
    }

    std::size_t numElements = 0;
    if (!parseSizeT(buffer.substr(pos, crlf - pos), numElements) || numElements > MAX_RESP_ELEMENTS) {
        result.status = ParseStatus::Error;
        result.errorMessage = "ERR Protocol error: invalid multibulk length";
        return result;
    }
    pos = crlf + 2;

    result.tokens.reserve(numElements);
    for (std::size_t i = 0; i < numElements; ++i) {
        if (pos >= buffer.size()) {
            result.status = ParseStatus::Incomplete;
            return result;
        }
        if (buffer[pos] != '$') {
            result.status = ParseStatus::Error;
            result.errorMessage = "ERR Protocol error: expected '$'";
            return result;
        }
        ++pos;

        crlf = buffer.find("\r\n", pos);
        if (crlf == std::string::npos) {
            if (buffer.size() - pos > 64) {
                result.status = ParseStatus::Error;
                result.errorMessage = "ERR Protocol error: invalid bulk length";
            } else {
                result.status = ParseStatus::Incomplete;
            }
            return result;
        }

        std::size_t len = 0;
        if (!parseSizeT(buffer.substr(pos, crlf - pos), len) || len > MAX_BULK_LEN) {
            result.status = ParseStatus::Error;
            result.errorMessage = "ERR Protocol error: invalid bulk length";
            return result;
        }
        pos = crlf + 2;

        if (buffer.size() - pos < len + 2) {
            result.status = ParseStatus::Incomplete;
            return result;
        }
        if (buffer[pos + len] != '\r' || buffer[pos + len + 1] != '\n') {
            result.status = ParseStatus::Error;
            result.errorMessage = "ERR Protocol error: invalid bulk string terminator";
            return result;
        }

        result.tokens.push_back(buffer.substr(pos, len));
        pos += len + 2;
    }

    result.status = ParseStatus::Complete;
    result.bytesConsumed = pos;
    return result;
}

std::string RedisCommandHandler::executeTokens(const std::vector<std::string>& tokens) {
    if (tokens.empty()) return errorReply("ERR Empty command");

    const std::string cmd = toUpper(tokens[0]);
    const std::string cmdLower = toLower(tokens[0]);
    RedisDatabase& db = RedisDatabase::getInstance();

    // --- Common Commands ---
    if (cmd == "PING") {
        if (tokens.size() == 1) return simpleString("PONG");
        if (tokens.size() == 2) return bulkString(tokens[1]);
        return wrongArityError(cmdLower);
    }
    if (cmd == "ECHO") {
        if (tokens.size() != 2) return wrongArityError(cmdLower);
        return bulkString(tokens[1]);
    }
    if (cmd == "FLUSHALL") {
        if (tokens.size() != 1) return wrongArityError(cmdLower);
        db.flushAll();
        return simpleString("OK");
    }

    // --- Key/Value Operations ---
    if (cmd == "SET") {
        if (tokens.size() != 3) return wrongArityError(cmdLower);
        db.set(tokens[1], tokens[2]);
        return simpleString("OK");
    }
    if (cmd == "GET") {
        if (tokens.size() != 2) return wrongArityError(cmdLower);
        std::string value;
        DbStatus status = db.get(tokens[1], value);
        if (status == DbStatus::WrongType) return wrongTypeError();
        if (status == DbStatus::NotFound) return nullBulkString();
        return bulkString(value);
    }
    if (cmd == "KEYS") {
        if (tokens.size() != 2) return wrongArityError(cmdLower);
        return arrayReply(db.keys(tokens[1]));
    }
    if (cmd == "TYPE") {
        if (tokens.size() != 2) return wrongArityError(cmdLower);
        return simpleString(db.type(tokens[1]));
    }
    if (cmd == "DEL" || cmd == "UNLINK") {
        if (tokens.size() < 2) return wrongArityError(cmdLower);
        long long deleted = 0;
        for (std::size_t i = 1; i < tokens.size(); ++i) {
            if (db.del(tokens[i])) ++deleted;
        }
        return integerReply(deleted);
    }
    if (cmd == "EXPIRE") {
        if (tokens.size() != 3) return wrongArityError(cmdLower);
        long long seconds = 0;
        if (!parseInt64(tokens[2], seconds)) {
            return errorReply("ERR value is not an integer or out of range");
        }
        return integerReply(db.expire(tokens[1], seconds) ? 1 : 0);
    }
    if (cmd == "RENAME") {
        if (tokens.size() != 3) return wrongArityError(cmdLower);
        if (!db.rename(tokens[1], tokens[2])) {
            return errorReply("ERR no such key");
        }
        return simpleString("OK");
    }

    // --- List Operations ---
    if (cmd == "LGET") {
        if (tokens.size() != 2) return wrongArityError(cmdLower);
        std::vector<std::string> items;
        if (db.lget(tokens[1], items) == DbStatus::WrongType) return wrongTypeError();
        return arrayReply(items);
    }
    if (cmd == "LLEN") {
        if (tokens.size() != 2) return wrongArityError(cmdLower);
        std::size_t len = 0;
        if (db.llen(tokens[1], len) == DbStatus::WrongType) return wrongTypeError();
        return integerReply(static_cast<long long>(len));
    }
    if (cmd == "LPUSH") {
        if (tokens.size() < 3) return wrongArityError(cmdLower);
        std::vector<std::string> values(tokens.begin() + 2, tokens.end());
        std::size_t newLen = 0;
        if (db.lpush(tokens[1], values, newLen) == DbStatus::WrongType) return wrongTypeError();
        return integerReply(static_cast<long long>(newLen));
    }
    if (cmd == "RPUSH") {
        if (tokens.size() < 3) return wrongArityError(cmdLower);
        std::vector<std::string> values(tokens.begin() + 2, tokens.end());
        std::size_t newLen = 0;
        if (db.rpush(tokens[1], values, newLen) == DbStatus::WrongType) return wrongTypeError();
        return integerReply(static_cast<long long>(newLen));
    }
    if (cmd == "LPOP") {
        if (tokens.size() != 2) return wrongArityError(cmdLower);
        std::string value;
        DbStatus status = db.lpop(tokens[1], value);
        if (status == DbStatus::WrongType) return wrongTypeError();
        if (status == DbStatus::NotFound) return nullBulkString();
        return bulkString(value);
    }
    if (cmd == "RPOP") {
        if (tokens.size() != 2) return wrongArityError(cmdLower);
        std::string value;
        DbStatus status = db.rpop(tokens[1], value);
        if (status == DbStatus::WrongType) return wrongTypeError();
        if (status == DbStatus::NotFound) return nullBulkString();
        return bulkString(value);
    }
    if (cmd == "LREM") {
        if (tokens.size() != 4) return wrongArityError(cmdLower);
        long long count = 0;
        if (!parseInt64(tokens[2], count)) {
            return errorReply("ERR value is not an integer or out of range");
        }
        long long removed = 0;
        if (db.lrem(tokens[1], count, tokens[3], removed) == DbStatus::WrongType) {
            return wrongTypeError();
        }
        return integerReply(removed);
    }
    if (cmd == "LINDEX") {
        if (tokens.size() != 3) return wrongArityError(cmdLower);
        long long index = 0;
        if (!parseInt64(tokens[2], index)) {
            return errorReply("ERR value is not an integer or out of range");
        }
        std::string value;
        DbStatus status = db.lindex(tokens[1], index, value);
        if (status == DbStatus::WrongType) return wrongTypeError();
        if (status == DbStatus::NotFound) return nullBulkString();
        return bulkString(value);
    }
    if (cmd == "LSET") {
        if (tokens.size() != 4) return wrongArityError(cmdLower);
        long long index = 0;
        if (!parseInt64(tokens[2], index)) {
            return errorReply("ERR value is not an integer or out of range");
        }
        DbStatus status = db.lset(tokens[1], index, tokens[3]);
        if (status == DbStatus::WrongType) return wrongTypeError();
        if (status == DbStatus::NotFound) return errorReply("ERR no such key");
        if (status == DbStatus::OutOfRange) return errorReply("ERR index out of range");
        return simpleString("OK");
    }

    // --- Hash Operations ---
    if (cmd == "HSET" || cmd == "HMSET") {
        if (tokens.size() < 4 || (tokens.size() % 2) != 0) return wrongArityError(cmdLower);
        std::vector<std::pair<std::string, std::string>> pairs;
        pairs.reserve((tokens.size() - 2) / 2);
        for (std::size_t i = 2; i < tokens.size(); i += 2) {
            pairs.emplace_back(tokens[i], tokens[i + 1]);
        }
        if (cmd == "HMSET") {
            if (db.hmset(tokens[1], pairs) == DbStatus::WrongType) return wrongTypeError();
            return simpleString("OK");
        }
        long long added = 0;
        if (db.hset(tokens[1], pairs, added) == DbStatus::WrongType) return wrongTypeError();
        return integerReply(added);
    }
    if (cmd == "HGET") {
        if (tokens.size() != 3) return wrongArityError(cmdLower);
        std::string value;
        DbStatus status = db.hget(tokens[1], tokens[2], value);
        if (status == DbStatus::WrongType) return wrongTypeError();
        if (status == DbStatus::NotFound) return nullBulkString();
        return bulkString(value);
    }
    if (cmd == "HEXISTS") {
        if (tokens.size() != 3) return wrongArityError(cmdLower);
        bool exists = false;
        if (db.hexists(tokens[1], tokens[2], exists) == DbStatus::WrongType) return wrongTypeError();
        return integerReply(exists ? 1 : 0);
    }
    if (cmd == "HDEL") {
        if (tokens.size() < 3) return wrongArityError(cmdLower);
        std::vector<std::string> fields(tokens.begin() + 2, tokens.end());
        long long deleted = 0;
        if (db.hdel(tokens[1], fields, deleted) == DbStatus::WrongType) return wrongTypeError();
        return integerReply(deleted);
    }
    if (cmd == "HLEN") {
        if (tokens.size() != 2) return wrongArityError(cmdLower);
        std::size_t len = 0;
        if (db.hlen(tokens[1], len) == DbStatus::WrongType) return wrongTypeError();
        return integerReply(static_cast<long long>(len));
    }
    if (cmd == "HKEYS") {
        if (tokens.size() != 2) return wrongArityError(cmdLower);
        std::vector<std::string> items;
        if (db.hkeys(tokens[1], items) == DbStatus::WrongType) return wrongTypeError();
        return arrayReply(items);
    }
    if (cmd == "HVALS") {
        if (tokens.size() != 2) return wrongArityError(cmdLower);
        std::vector<std::string> items;
        if (db.hvals(tokens[1], items) == DbStatus::WrongType) return wrongTypeError();
        return arrayReply(items);
    }
    if (cmd == "HGETALL") {
        if (tokens.size() != 2) return wrongArityError(cmdLower);
        std::vector<std::pair<std::string, std::string>> pairs;
        if (db.hgetall(tokens[1], pairs) == DbStatus::WrongType) return wrongTypeError();
        std::vector<std::string> flat;
        flat.reserve(pairs.size() * 2);
        for (const auto& [f, v] : pairs) {
            flat.push_back(f);
            flat.push_back(v);
        }
        return arrayReply(flat);
    }

    return errorReply("ERR Unknown or unimplemented command '" + cmd + "'");
}

std::string RedisCommandHandler::processCommand(const std::string& commandLine) {
    if (commandLine.empty()) return errorReply("ERR Empty command");

    ParsedCommand parsed;
    if (commandLine[0] != '*' && commandLine.find('\n') == std::string::npos) {
        parsed = parseCommand(commandLine + "\n");
    } else {
        parsed = parseCommand(commandLine);
    }

    if (parsed.status == ParseStatus::Error) {
        return errorReply(parsed.errorMessage);
    }
    if (parsed.status == ParseStatus::Incomplete || parsed.tokens.empty()) {
        return errorReply("ERR Empty command");
    }
    return executeTokens(parsed.tokens);
}