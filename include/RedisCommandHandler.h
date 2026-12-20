#ifndef REDIS_COMMAND_HANDLER_H
#define REDIS_COMMAND_HANDLER_H

#include <cstddef>
#include <string>
#include <vector>

enum class ParseStatus {
    Complete,
    Incomplete,
    Error
};

struct ParsedCommand {
    ParseStatus status = ParseStatus::Incomplete;
    std::vector<std::string> tokens;
    std::size_t bytesConsumed = 0;
    std::string errorMessage;
};

class RedisCommandHandler {
public:
    RedisCommandHandler();

    // Parse one RESP array or newline-terminated inline command from the front of buffer.
    static ParsedCommand parseCommand(const std::string& buffer);

    // Execute already-tokenized command and return a RESP-formatted response.
    std::string executeTokens(const std::vector<std::string>& tokens);

    // Process a single complete command string and return a RESP-formatted response.
    std::string processCommand(const std::string& commandLine);
};

#endif