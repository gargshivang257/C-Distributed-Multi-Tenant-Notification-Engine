#ifndef TELEMETRY_SERVER_HPP
#define TELEMETRY_SERVER_HPP

#include <atomic>
#include <cstdint>
#include <iostream>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>

#ifdef _WIN32
    #ifndef WIN32_LEAN_AND_MEAN
        #define WIN32_LEAN_AND_MEAN
    #endif
    #include <winsock2.h>
    #include <ws2tcpip.h>
    #pragma comment(lib, "Ws2_32.lib")
#else
    #include <netinet/in.h>
    #include <sys/select.h>
    #include <sys/socket.h>
    #include <sys/time.h>
    #include <unistd.h>
#endif

#include "gateway/MetricsEngine.hpp"

class TelemetryServer {
public:
    static TelemetryServer& Instance() {
        static TelemetryServer instance;
        return instance;
    }

    void Start(uint16_t port = 8080) {
        if (running_.exchange(true)) return;

#ifdef _WIN32
        WSADATA wsaData;
        if (WSAStartup(MAKEWORD(2, 2), &wsaData) != 0) {
            std::cerr << "[TELEMETRY METRICS] Failed to initialize Winsock.\n";
            running_.store(false);
            return;
        }
#endif

        server_fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (server_fd_ == kInvalidSocket) {
            std::cerr << "[TELEMETRY METRICS] Socket allocation error.\n";
            CloseCleanup();
            running_.store(false);
            return;
        }

        int opt = 1;
        setsockopt(server_fd_, SOL_SOCKET, SO_REUSEADDR,
                   reinterpret_cast<const char*>(&opt), sizeof(opt));

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = INADDR_ANY;
        address.sin_port = htons(port);

        if (bind(server_fd_, reinterpret_cast<struct sockaddr*>(&address), sizeof(address)) < 0) {
            std::cerr << "[TELEMETRY METRICS] Socket binding failed on port " << port << ".\n";
            CloseSocket(server_fd_);
            server_fd_ = kInvalidSocket;
            CloseCleanup();
            running_.store(false);
            return;
        }

        if (listen(server_fd_, 10) < 0) {
            std::cerr << "[TELEMETRY METRICS] Listen state failed.\n";
            CloseSocket(server_fd_);
            server_fd_ = kInvalidSocket;
            CloseCleanup();
            running_.store(false);
            return;
        }

        std::cout << "[TELEMETRY METRICS] Asynchronous HTTP Telemetry Server live on http://localhost:"
                  << port << "/metrics\n";

        server_thread_ = std::thread(&TelemetryServer::ListenLoop, this);
    }

    void Stop() {
        if (!running_.exchange(false)) return;

        if (server_thread_.joinable()) {
            server_thread_.join();
        }

        if (server_fd_ != kInvalidSocket) {
            CloseSocket(server_fd_);
            server_fd_ = kInvalidSocket;
        }
        CloseCleanup();

        std::cout << "[TELEMETRY METRICS] Telemetry Server shutdown complete.\n";
    }

private:
#ifdef _WIN32
    using SocketHandle = SOCKET;
    static constexpr SocketHandle kInvalidSocket = INVALID_SOCKET;
#else
    using SocketHandle = int;
    static constexpr SocketHandle kInvalidSocket = -1;
#endif

    TelemetryServer() = default;
    ~TelemetryServer() { Stop(); }

    static void CloseSocket(SocketHandle fd) {
#ifdef _WIN32
        closesocket(fd);
#else
        close(fd);
#endif
    }

    static void CloseCleanup() {
#ifdef _WIN32
        WSACleanup();
#endif
    }

    static void ConfigureClientTimeouts(SocketHandle client_fd) {
#ifdef _WIN32
        DWORD timeout_ms = 5000;
        setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO,
                   reinterpret_cast<const char*>(&timeout_ms), sizeof(timeout_ms));
        setsockopt(client_fd, SOL_SOCKET, SO_SNDTIMEO,
                   reinterpret_cast<const char*>(&timeout_ms), sizeof(timeout_ms));
#else
        struct timeval io_timeout{};
        io_timeout.tv_sec = 5;
        io_timeout.tv_usec = 0;
        setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO, &io_timeout, sizeof(io_timeout));
        setsockopt(client_fd, SOL_SOCKET, SO_SNDTIMEO, &io_timeout, sizeof(io_timeout));
#endif
    }

    static std::string_view ExtractRequestPath(std::string_view request) {
        size_t line_end = request.find("\r\n");
        if (line_end == std::string_view::npos) {
            line_end = request.find('\n');
        }
        std::string_view request_line =
            (line_end == std::string_view::npos) ? request : request.substr(0, line_end);

        size_t first_space = request_line.find(' ');
        if (first_space == std::string_view::npos) {
            return {};
        }

        size_t path_start = request_line.find_first_not_of(' ', first_space);
        if (path_start == std::string_view::npos) {
            return {};
        }

        size_t path_end = request_line.find(' ', path_start);
        if (path_end == std::string_view::npos) {
            return request_line.substr(path_start);
        }
        return request_line.substr(path_start, path_end - path_start);
    }

    void ListenLoop() {
        while (running_.load(std::memory_order_acquire)) {
            fd_set read_fds;
            FD_ZERO(&read_fds);
            FD_SET(server_fd_, &read_fds);

            timeval tv{};
            tv.tv_sec = 1;
            tv.tv_usec = 0;

#ifdef _WIN32
            int ready = select(0, &read_fds, nullptr, nullptr, &tv);
#else
            int ready = select(server_fd_ + 1, &read_fds, nullptr, nullptr, &tv);
#endif
            if (ready <= 0) {
                continue;
            }

            if (!running_.load(std::memory_order_acquire)) {
                break;
            }

            sockaddr_in client_addr{};
#ifdef _WIN32
            int addr_len = sizeof(client_addr);
            SocketHandle client_fd =
                accept(server_fd_, reinterpret_cast<struct sockaddr*>(&client_addr), &addr_len);
#else
            socklen_t addr_len = sizeof(client_addr);
            SocketHandle client_fd =
                accept(server_fd_, reinterpret_cast<struct sockaddr*>(&client_addr), &addr_len);
#endif

            if (client_fd == kInvalidSocket) {
                continue;
            }

            ConfigureClientTimeouts(client_fd);

            char buffer[2048] = {0};
#ifdef _WIN32
            int bytes_read = recv(client_fd, buffer, sizeof(buffer) - 1, 0);
#else
            ssize_t bytes_read = read(client_fd, buffer, sizeof(buffer) - 1);
#endif

            if (bytes_read <= 0) {
                CloseSocket(client_fd);
                continue;
            }

            std::string_view request_view(buffer, static_cast<size_t>(bytes_read));
            std::string_view path = ExtractRequestPath(request_view);

            std::string response_str;
            if (path == "/metrics") {
                std::string metric_payload = MetricsEngine::Instance().GeneratePrometheusFormat();
                std::ostringstream http_response;
                http_response << "HTTP/1.1 200 OK\r\n"
                              << "Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"
                              << "Content-Length: " << metric_payload.length() << "\r\n"
                              << "Connection: close\r\n\r\n"
                              << metric_payload;
                response_str = http_response.str();
            } else {
                static constexpr const char kNotFoundBody[] = "Not Found";
                std::ostringstream http_response;
                http_response << "HTTP/1.1 404 Not Found\r\n"
                              << "Content-Type: text/plain; charset=utf-8\r\n"
                              << "Content-Length: " << (sizeof(kNotFoundBody) - 1) << "\r\n"
                              << "Connection: close\r\n\r\n"
                              << kNotFoundBody;
                response_str = http_response.str();
            }

            send(client_fd, response_str.c_str(), static_cast<int>(response_str.length()), 0);
            CloseSocket(client_fd);
        }
    }

    std::atomic<bool> running_{false};
    SocketHandle server_fd_{kInvalidSocket};
    std::thread server_thread_;
};

#endif
