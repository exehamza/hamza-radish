#include "RedisServer.h"
#include "RedisCommandHandler.h"
#include "RedisDatabase.h"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstring>
#include <iostream>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace {

std::atomic<bool> g_shutdownRequested{false};
static_assert(std::atomic<bool>::is_always_lock_free,
              "std::atomic<bool> must be lock-free for signal safety");

void handleSignal(int) {
    g_shutdownRequested.store(true, std::memory_order_relaxed);
}

bool sendAll(int fd, const std::string& data) {
    std::size_t totalSent = 0;
    int flags = 0;
#ifdef MSG_NOSIGNAL
    flags = MSG_NOSIGNAL;
#endif
    while (totalSent < data.size()) {
        ssize_t sent = send(fd, data.data() + totalSent, data.size() - totalSent, flags);
        if (sent < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (sent == 0) return false;
        totalSent += static_cast<std::size_t>(sent);
    }
    return true;
}

} // namespace

RedisServer::RedisServer(int port, std::string dbFile)
    : port(port),
      dbFile(std::move(dbFile)),
      server_socket(-1),
      running(false),
      stop_persistence(false) {}

RedisServer::~RedisServer() {
    shutdown();
    stopPersistenceLoop();
    shutdownAllClients();
    if (server_socket != -1) {
        close(server_socket);
        server_socket = -1;
    }
}

void RedisServer::shutdown() {
    running = false;
    {
        std::lock_guard<std::mutex> lock(persist_cv_mutex);
        stop_persistence = true;
    }
    persist_cv.notify_all();
}

void RedisServer::startPersistenceLoop() {
    {
        std::lock_guard<std::mutex> lock(persist_cv_mutex);
        stop_persistence = false;
    }
    persist_thread = std::thread([this]() {
        while (true) {
            std::unique_lock<std::mutex> lock(persist_cv_mutex);
            bool stopping = persist_cv.wait_for(
                lock,
                std::chrono::seconds(300),
                [this]() {
                    return stop_persistence || !running.load() ||
                           g_shutdownRequested.load(std::memory_order_relaxed);
                }
            );
            if (stopping) break;
            lock.unlock();

            if (!RedisDatabase::getInstance().dump(dbFile)) {
                std::cerr << "Warning: failed to persist database to " << dbFile << "\n";
            }
        }
    });
}

void RedisServer::stopPersistenceLoop() {
    {
        std::lock_guard<std::mutex> lock(persist_cv_mutex);
        stop_persistence = true;
    }
    persist_cv.notify_all();
    if (persist_thread.joinable()) {
        persist_thread.join();
    }
}

void RedisServer::reapFinishedClients() {
    std::vector<std::shared_ptr<ClientState>> finished;
    {
        std::lock_guard<std::mutex> lock(clients_mutex);
        for (auto it = clients.begin(); it != clients.end();) {
            if ((*it)->done.load()) {
                finished.push_back(*it);
                it = clients.erase(it);
            } else {
                ++it;
            }
        }
    }
    for (auto& state : finished) {
        if (state->thread.joinable()) state->thread.join();
    }
}

void RedisServer::shutdownAllClients() {
    std::vector<std::shared_ptr<ClientState>> active;
    {
        std::lock_guard<std::mutex> lock(clients_mutex);
        for (auto& state : clients) {
            if (state->fd != -1) {
                ::shutdown(state->fd, SHUT_RDWR);
            }
        }
        active.swap(clients);
    }
    for (auto& state : active) {
        if (state->thread.joinable()) state->thread.join();
    }
}

void RedisServer::run() {
    g_shutdownRequested.store(false, std::memory_order_relaxed);
    running = true;

    std::signal(SIGPIPE, SIG_IGN);
    std::signal(SIGINT, handleSignal);
    std::signal(SIGTERM, handleSignal);

    if (RedisDatabase::getInstance().load(dbFile)) {
        std::cout << "Database loaded from " << dbFile << "\n";
    } else {
        std::cout << "No existing database loaded; starting fresh.\n";
    }

    server_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (server_socket < 0) {
        std::cerr << "Error creating server socket: " << std::strerror(errno) << "\n";
        running = false;
        return;
    }

    int opt = 1;
    setsockopt(server_socket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(static_cast<uint16_t>(port));
    serverAddr.sin_addr.s_addr = INADDR_ANY;

    if (bind(server_socket, reinterpret_cast<struct sockaddr*>(&serverAddr), sizeof(serverAddr)) < 0) {
        std::cerr << "Error binding server socket: " << std::strerror(errno) << "\n";
        close(server_socket);
        server_socket = -1;
        running = false;
        return;
    }

    if (listen(server_socket, 128) < 0) {
        std::cerr << "Error listening on server socket: " << std::strerror(errno) << "\n";
        close(server_socket);
        server_socket = -1;
        running = false;
        return;
    }

    startPersistenceLoop();
    std::cout << "Redis Server Listening on Port " << port << "\n";

    RedisCommandHandler cmdHandler;

    while (running && !g_shutdownRequested.load(std::memory_order_relaxed)) {
        reapFinishedClients();

        pollfd pfd{};
        pfd.fd = server_socket;
        pfd.events = POLLIN;
        int ready = poll(&pfd, 1, 200);
        if (ready < 0) {
            if (errno == EINTR) continue;
            if (running && !g_shutdownRequested.load(std::memory_order_relaxed)) {
                std::cerr << "Error polling server socket: " << std::strerror(errno) << "\n";
            }
            break;
        }
        if (ready == 0) continue;

        int client_socket = accept(server_socket, nullptr, nullptr);
        if (client_socket < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
            if (running && !g_shutdownRequested.load(std::memory_order_relaxed)) {
                std::cerr << "Error accepting client connection: " << std::strerror(errno) << "\n";
            }
            break;
        }

        auto state = std::make_shared<ClientState>(client_socket);
        state->thread = std::thread([this, state, client_socket, &cmdHandler]() {
            std::vector<char> buffer(4096);
            std::string readBuffer;
            bool keepAlive = true;

            while (keepAlive && running && !g_shutdownRequested.load(std::memory_order_relaxed)) {
                ssize_t bytes = recv(client_socket, buffer.data(), buffer.size(), 0);
                if (bytes < 0) {
                    if (errno == EINTR) continue;
                    break;
                }
                if (bytes == 0) break;

                readBuffer.append(buffer.data(), static_cast<std::size_t>(bytes));

                while (!readBuffer.empty()) {
                    ParsedCommand parsed = RedisCommandHandler::parseCommand(readBuffer);
                    if (parsed.status == ParseStatus::Incomplete) {
                        break;
                    }
                    if (parsed.status == ParseStatus::Error) {
                        sendAll(client_socket, "-" + parsed.errorMessage + "\r\n");
                        keepAlive = false;
                        break;
                    }

                    readBuffer.erase(0, parsed.bytesConsumed);
                    if (parsed.tokens.empty()) {
                        continue;
                    }

                    std::string response = cmdHandler.executeTokens(parsed.tokens);
                    if (!sendAll(client_socket, response)) {
                        keepAlive = false;
                        break;
                    }
                }
            }

            {
                std::lock_guard<std::mutex> lock(clients_mutex);
                if (state->fd != -1) {
                    close(state->fd);
                    state->fd = -1;
                }
            }
            state->done = true;
        });

        {
            std::lock_guard<std::mutex> lock(clients_mutex);
            clients.push_back(std::move(state));
        }
    }

    shutdown();
    stopPersistenceLoop();

    if (server_socket != -1) {
        close(server_socket);
        server_socket = -1;
    }
    shutdownAllClients();

    if (RedisDatabase::getInstance().dump(dbFile)) {
        std::cout << "Database saved to " << dbFile << "\n";
    } else {
        std::cerr << "Warning: failed to save database to " << dbFile << "\n";
    }
    std::cout << "Server Shutdown Complete\n";
}