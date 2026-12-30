#ifndef CORO_HTTP_LOOPBACK_SERVER_HPP_
#define CORO_HTTP_LOOPBACK_SERVER_HPP_

#include "coro_http/coro_task.hpp"
#include "coro_http/http_parser.hpp"
#include "coro_http/timing_wheel.hpp"

#include <atomic>
#include <cstdint>
#include <cstring>
#include <functional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace coro_http {

#ifdef _WIN32
using SocketHandle = SOCKET;
inline constexpr SocketHandle kInvalidSocket = INVALID_SOCKET;
#else
using SocketHandle = int;
inline constexpr SocketHandle kInvalidSocket = -1;
#endif

inline void close_socket(SocketHandle s) noexcept {
    if (s == kInvalidSocket) {
        return;
    }
#ifdef _WIN32
    closesocket(s);
#else
    ::close(s);
#endif
}

inline void set_nonblocking(SocketHandle s) {
#ifdef _WIN32
    u_long mode = 1;
    if (ioctlsocket(s, FIONBIO, &mode) != 0) {
        throw std::runtime_error("ioctlsocket(FIONBIO) failed");
    }
#else
    const int flags = fcntl(s, F_GETFL, 0);
    if (flags < 0 || fcntl(s, F_SETFL, flags | O_NONBLOCK) < 0) {
        throw std::runtime_error("fcntl(O_NONBLOCK) failed");
    }
#endif
}

struct WinsockGuard {
    WinsockGuard() {
#ifdef _WIN32
        WSADATA wsa{};
        if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
            throw std::runtime_error("WSAStartup failed");
        }
#endif
    }
    ~WinsockGuard() noexcept {
#ifdef _WIN32
        WSACleanup();
#endif
    }
    WinsockGuard(const WinsockGuard&) = delete;
    WinsockGuard& operator=(const WinsockGuard&) = delete;
};

using CoroRouteHandler = std::function<Task<HttpResponse>(const HttpRequestView&)>;

/// Non-blocking single-thread event-loop HTTP/1.1 micro-reactor dispatching C++20 `Task<HttpResponse>`
/// coroutine handlers with pipelined Keep-Alive framing and O(1) timing-wheel idle eviction.
class MicroReactorServer {
public:
    explicit MicroReactorServer(std::size_t idle_timeout_ticks = 20)
        : idle_timeout_ticks_(idle_timeout_ticks) {}

    ~MicroReactorServer() noexcept { stop_and_close(); }

    void route(std::string method_and_path, CoroRouteHandler handler) {
        routes_.emplace(std::move(method_and_path), std::move(handler));
    }

    /// Binds to `127.0.0.1:0` (OS-assigned ephemeral port) and returns the bound TCP port.
    [[nodiscard]] std::uint16_t bind_ephemeral_loopback() {
        listen_fd_ = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
        if (listen_fd_ == kInvalidSocket) {
            throw std::runtime_error("socket() failed");
        }

        int opt = 1;
#ifdef _WIN32
        setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&opt), sizeof(opt));
#else
        setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#endif
        set_nonblocking(listen_fd_);

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = htons(0);

        if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
            close_socket(listen_fd_);
            listen_fd_ = kInvalidSocket;
            throw std::runtime_error("bind(127.0.0.1:0) failed");
        }
        if (::listen(listen_fd_, 64) != 0) {
            close_socket(listen_fd_);
            listen_fd_ = kInvalidSocket;
            throw std::runtime_error("listen() failed");
        }

        sockaddr_in bound{};
#ifdef _WIN32
        int len = sizeof(bound);
#else
        socklen_t len = sizeof(bound);
#endif
        if (::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&bound), &len) != 0) {
            throw std::runtime_error("getsockname() failed");
        }
        return ntohs(bound.sin_port);
    }

    /// Runs one non-blocking `poll` / `WSAPoll` reactor iteration (`timeout_ms`) + advances timing wheel.
    void poll_once(int timeout_ms) {
        if (listen_fd_ == kInvalidSocket) {
            return;
        }

#ifdef _WIN32
        std::vector<WSAPOLLFD> fds;
#else
        std::vector<pollfd> fds;
#endif
        fds.reserve(1 + conns_.size());
        fds.push_back({listen_fd_, POLLIN, 0});

        std::vector<std::uint64_t> conn_ids;
        conn_ids.reserve(conns_.size());
        for (const auto& [cid, c] : conns_) {
            short events = POLLIN;
            if (!c.tx_buf.empty()) {
                events = static_cast<short>(events | POLLOUT);
            }
            fds.push_back({c.fd, events, 0});
            conn_ids.push_back(cid);
        }

#ifdef _WIN32
        const int ready = WSAPoll(fds.data(), static_cast<ULONG>(fds.size()), timeout_ms);
#else
        const int ready = ::poll(fds.data(), static_cast<nfds_t>(fds.size()), timeout_ms);
#endif
        if (ready > 0) {
            if ((fds[0].revents & POLLIN) != 0) {
                accept_ready_clients();
            }

            for (std::size_t i = 0; i < conn_ids.size(); ++i) {
                const short rev = fds[i + 1].revents;
                if (rev == 0) {
                    continue;
                }
                const std::uint64_t cid = conn_ids[i];
                if ((rev & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
                    evict_connection(cid);
                    continue;
                }
                if ((rev & POLLIN) != 0) {
                    if (!handle_readable(cid)) {
                        evict_connection(cid);
                        continue;
                    }
                }
                if ((rev & POLLOUT) != 0) {
                    if (!handle_writable(cid)) {
                        evict_connection(cid);
                        continue;
                    }
                }
            }
        }

        for (const std::uint64_t expired_id : wheel_.advance_tick()) {
            evict_connection(expired_id);
            ++idle_evictions_;
        }
    }

    void stop_and_close() noexcept {
        for (auto& [cid, c] : conns_) {
            (void)cid;
            close_socket(c.fd);
        }
        conns_.clear();
        close_socket(listen_fd_);
        listen_fd_ = kInvalidSocket;
    }

    [[nodiscard]] std::size_t active_connections() const noexcept { return conns_.size(); }
    [[nodiscard]] std::uint64_t idle_evictions() const noexcept { return idle_evictions_; }

private:
    struct ConnState {
        SocketHandle fd{kInvalidSocket};
        std::string rx_buf{};
        std::string tx_buf{};
        bool close_after_tx{false};
    };

    void accept_ready_clients() {
        while (true) {
            SocketHandle client = ::accept(listen_fd_, nullptr, nullptr);
            if (client == kInvalidSocket) {
                break;
            }
            set_nonblocking(client);
            const std::uint64_t cid = ++next_conn_id_;
            conns_.emplace(cid, ConnState{client, {}, {}, false});
            wheel_.schedule_or_refresh(cid, idle_timeout_ticks_);
        }
    }

    bool handle_readable(std::uint64_t cid) {
        auto it = conns_.find(cid);
        if (it == conns_.end()) {
            return false;
        }
        ConnState& c = it->second;

        char scratch[4096];
#ifdef _WIN32
        const int n = ::recv(c.fd, scratch, sizeof(scratch), 0);
#else
        const ssize_t n = ::recv(c.fd, scratch, sizeof(scratch), 0);
#endif
        if (n <= 0) {
            return false;
        }

        c.rx_buf.append(scratch, static_cast<std::size_t>(n));
        wheel_.schedule_or_refresh(cid, idle_timeout_ticks_);

        // Process all complete pipelined HTTP/1.1 requests in rx_buf via C++20 coroutine dispatch
        while (!c.rx_buf.empty()) {
            const ParseOutcome parsed = parse_http11_request(c.rx_buf);
            if (parsed.status == ParseStatus::incomplete) {
                break;
            }
            if (parsed.status != ParseStatus::complete) {
                HttpResponse bad{400, "Bad Request", "application/json", "{\"error\":\"malformed_http\"}"};
                c.tx_buf.append(bad.serialize(false));
                c.close_after_tx = true;
                c.rx_buf.clear();
                break;
            }

            const bool keep = parsed.request.keep_alive;
            HttpResponse resp = dispatch_coro(parsed.request).sync_wait();
            c.tx_buf.append(resp.serialize(keep));
            c.rx_buf.erase(0, parsed.request.total_consumed_bytes);
            if (!keep) {
                c.close_after_tx = true;
                break;
            }
        }

        return handle_writable(cid);
    }

    bool handle_writable(std::uint64_t cid) {
        auto it = conns_.find(cid);
        if (it == conns_.end()) {
            return false;
        }
        ConnState& c = it->second;
        if (c.tx_buf.empty()) {
            return !c.close_after_tx;
        }

#ifdef _WIN32
        const int sent = ::send(c.fd, c.tx_buf.data(), static_cast<int>(c.tx_buf.size()), 0);
#else
        const ssize_t sent = ::send(c.fd, c.tx_buf.data(), c.tx_buf.size(), 0);
#endif
        if (sent > 0) {
            c.tx_buf.erase(0, static_cast<std::size_t>(sent));
            wheel_.schedule_or_refresh(cid, idle_timeout_ticks_);
        }
        if (c.tx_buf.empty() && c.close_after_tx) {
            return false;
        }
        return true;
    }

    Task<HttpResponse> dispatch_coro(const HttpRequestView& req) {
        std::string key;
        key.reserve(req.method.size() + 1 + req.path.size());
        key.append(req.method);
        key.push_back(' ');
        key.append(req.path);

        const auto it = routes_.find(key);
        if (it == routes_.end()) {
            co_return HttpResponse{404, "Not Found", "application/json", "{\"error\":\"not_found\"}"};
        }
        co_return co_await it->second(req);
    }

    void evict_connection(std::uint64_t cid) noexcept {
        const auto it = conns_.find(cid);
        if (it != conns_.end()) {
            close_socket(it->second.fd);
            conns_.erase(it);
        }
        wheel_.cancel(cid);
    }

    SocketHandle listen_fd_{kInvalidSocket};
    std::size_t idle_timeout_ticks_;
    std::uint64_t next_conn_id_{0};
    std::uint64_t idle_evictions_{0};
    std::unordered_map<std::uint64_t, ConnState> conns_{};
    std::unordered_map<std::string, CoroRouteHandler> routes_{};
    HashedTimingWheel<std::uint64_t, 256> wheel_{};
};

} // namespace coro_http

#endif // CORO_HTTP_LOOPBACK_SERVER_HPP_
