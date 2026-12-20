#ifndef REDIS_SERVER_H
#define REDIS_SERVER_H

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

class RedisServer {
public:
    explicit RedisServer(int port, std::string dbFile = "dump.my_rdb");
    ~RedisServer();

    void run();
    void shutdown();

private:
    struct ClientState {
        int fd;
        std::atomic<bool> done{false};
        std::thread thread;
        explicit ClientState(int socketFd) : fd(socketFd) {}
    };

    void reapFinishedClients();
    void shutdownAllClients();
    void startPersistenceLoop();
    void stopPersistenceLoop();

    int port;
    std::string dbFile;
    int server_socket;
    std::atomic<bool> running;

    std::mutex clients_mutex;
    std::vector<std::shared_ptr<ClientState>> clients;

    std::mutex persist_cv_mutex;
    std::condition_variable persist_cv;
    std::thread persist_thread;
    bool stop_persistence;
};

#endif