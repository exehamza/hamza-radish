#include "RedisServer.h"

#include <charconv>
#include <iostream>
#include <string>

namespace {

bool parsePort(const char* arg, int& port) {
    std::string s(arg);
    if (s.empty()) return false;
    int value = 0;
    const char* begin = s.data();
    const char* end = begin + s.size();
    auto [ptr, ec] = std::from_chars(begin, end, value);
    if (ec != std::errc{} || ptr != end || value < 1 || value > 65535) {
        return false;
    }
    port = value;
    return true;
}

} // namespace

int main(int argc, char* argv[]) {
    int port = 6379;
    std::string dbFile = "dump.my_rdb";

    if (argc >= 2 && !parsePort(argv[1], port)) {
        std::cerr << "Invalid port: " << argv[1] << " (expected 1-65535)\n";
        return 1;
    }
    if (argc >= 3) {
        dbFile = argv[2];
    }

    RedisServer server(port, dbFile);
    server.run();
    return 0;
}