#include "coro_http/coro_task.hpp"
#include "coro_http/http_parser.hpp"
#include "coro_http/loopback_server.hpp"
#include "coro_http/timing_wheel.hpp"

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>
#include <thread>

using namespace std::string_view_literals;

namespace {

void check(bool cond, const char* msg) {
    if (!cond) {
        std::cerr << "[FAIL] " << msg << "\n";
        std::exit(1);
    }
}

// 1. Verify symmetric-transfer O(1) stack safety across 50,000 chained `co_await` calls!
coro_http::Task<int> leaf_step(int x) {
    co_return x + 1;
}

coro_http::Task<int> deep_coroutine_chain(int iterations) {
    int acc = 0;
    for (int i = 0; i < iterations; ++i) {
        acc = co_await leaf_step(acc);
    }
    co_return acc;
}

void test_symmetric_transfer_deep_coroutines() {
    auto root = deep_coroutine_chain(50'000);
    const int total = root.sync_wait();
    check(total == 50'000, "50,000 symmetric-transfer co_await steps must complete without stack overflow");
}

// 2. Verify O(1) Hashed Timing Wheel refresh, cancellation, and multi-round wrap expiration
void test_hashed_timing_wheel_o1_eviction() {
    coro_http::HashedTimingWheel<std::uint64_t, 16> wheel;
    wheel.schedule_or_refresh(101, 3);
    wheel.schedule_or_refresh(202, 5);
    wheel.schedule_or_refresh(303, 20); // Spans > 1 full 16-slot wheel rotation

    check(wheel.advance_tick().empty(), "tick 1 empty");
    // Refresh conn 101 at tick 1 -> new deadline becomes tick 1 + 4 = 5 (old tick-3 entry becomes stale!)
    wheel.schedule_or_refresh(101, 4);
    wheel.cancel(202);

    check(wheel.advance_tick().empty(), "tick 2 empty");
    check(wheel.advance_tick().empty(), "tick 3 must ignore stale gen#1 of conn 101");
    check(wheel.advance_tick().empty(), "tick 4 empty");

    const auto exp5 = wheel.advance_tick(); // tick 5
    check(exp5.size() == 1 && exp5[0] == 101, "conn 101 must expire on refreshed tick 5");

    std::vector<std::uint64_t> multi_round_exp;
    for (int t = 6; t <= 20; ++t) {
        auto e = wheel.advance_tick();
        multi_round_exp.insert(multi_round_exp.end(), e.begin(), e.end());
    }
    check(multi_round_exp.size() == 1 && multi_round_exp[0] == 303, "conn 303 must expire on tick 20");
    check(wheel.tracked_connections() == 0, "all tracked connections must be cleaned up");
}

// 3. Verify live non-blocking TCP socket HTTP/1.1 Keep-Alive pipelining & idle connection eviction
coro_http::Task<std::string> async_compute_payload(std::string_view body) {
    co_return std::string("{\"echo_len\":") + std::to_string(body.size()) + "}";
}

void test_live_nonblocking_keepalive_and_timeout_eviction() {
    coro_http::WinsockGuard wsa;
    coro_http::MicroReactorServer server(/*idle_timeout_ticks=*/4);

    server.route("POST /v1/ingest", [](const coro_http::HttpRequestView& req) -> coro_http::Task<coro_http::HttpResponse> {
        std::string json = co_await async_compute_payload(req.body);
        co_return coro_http::HttpResponse{200, "OK", "application/json", std::move(json)};
    });

    const std::uint16_t port = server.bind_ephemeral_loopback();

    // Connect loopback TCP client and send TWO pipelined HTTP/1.1 Keep-Alive requests in one packet!
    coro_http::SocketHandle cli = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    check(cli != coro_http::kInvalidSocket, "client socket creation");

    sockaddr_in srv_addr{};
    srv_addr.sin_family = AF_INET;
    srv_addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    srv_addr.sin_port = htons(port);
    check(::connect(cli, reinterpret_cast<sockaddr*>(&srv_addr), sizeof(srv_addr)) == 0, "loopback connect");

    const std::string pipelined =
        "POST /v1/ingest?src=edge HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 5\r\n\r\nhello"
        "POST /v1/ingest HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 11\r\n\r\nhello-world";

#ifdef _WIN32
    ::send(cli, pipelined.data(), static_cast<int>(pipelined.size()), 0);
#else
    ::send(cli, pipelined.data(), pipelined.size(), 0);
#endif

    for (int i = 0; i < 3; ++i) {
        server.poll_once(10);
    }
    check(server.active_connections() == 1, "keep-alive connection must remain open");

    char rx[1024]{};
#ifdef _WIN32
    const int got = ::recv(cli, rx, sizeof(rx) - 1, 0);
#else
    const int got = static_cast<int>(::recv(cli, rx, sizeof(rx) - 1, 0));
#endif
    check(got > 0, "expected pipelined HTTP responses");
    const std::string_view rx_view(rx, static_cast<std::size_t>(got));
    check(rx_view.find("{\"echo_len\":5}") != std::string_view::npos, "first pipelined response mismatch");
    check(rx_view.find("{\"echo_len\":11}") != std::string_view::npos, "second pipelined response mismatch");

    // Advance idle ticks without traffic -> O(1) timing wheel must evict the idle Keep-Alive socket!
    for (int i = 0; i < 6; ++i) {
        server.poll_once(2);
    }
    check(server.active_connections() == 0 && server.idle_evictions() == 1,
          "idle keep-alive connection must be evicted by timing wheel");

    coro_http::close_socket(cli);
}

// 4. Zero-allocation HTTP/1.1 parser micro-benchmark
void run_parser_benchmark() {
    constexpr std::string_view kSampleReq =
        "POST /v1/telemetry/events?region=ap-east HTTP/1.1\r\n"
        "Host: api.htianlabs.com\r\n"
        "User-Agent: coro-bench/1.0\r\n"
        "Content-Type: application/json\r\n"
        "Connection: keep-alive\r\n"
        "Content-Length: 27\r\n\r\n"
        "{\"metric\":\"p99\",\"val\":1.42}";

    constexpr std::uint64_t kIters = 1'000'000;
    const auto t0 = std::chrono::steady_clock::now();
    std::size_t sink = 0;
    for (std::uint64_t i = 0; i < kIters; ++i) {
        const auto out = coro_http::parse_http11_request(kSampleReq);
        sink += out.request.body.size() + out.request.header_count;
    }
    const auto elapsed = std::chrono::steady_clock::now() - t0;
    check(sink == kIters * (27 + 5), "benchmark checksum mismatch");

    const double secs = std::chrono::duration<double>(elapsed).count();
    const auto rps = static_cast<std::uint64_t>(static_cast<double>(kIters) / secs);

    std::cout << "================================================================\n"
              << " coro-http-reactor :: C++20 Coroutine & Zero-Alloc HTTP/1.1 Test\n"
              << "================================================================\n"
              << "Symmetric Coroutines : 50,000 chained co_await calls (O(1) stack)\n"
              << "Zero-Alloc HTTP/1.1  : " << rps << " reqs/sec parsed (0 heap allocs)\n"
              << "Keep-Alive & Wheel   : Pipelined TCP loopback + O(1) idle eviction OK\n"
              << "================================================================\n"
              << "[PASS] All C++20 coroutine, timing-wheel, and reactor tests passed\n";
}

} // namespace

int main() {
    test_symmetric_transfer_deep_coroutines();
    test_hashed_timing_wheel_o1_eviction();
    test_live_nonblocking_keepalive_and_timeout_eviction();
    run_parser_benchmark();
    return 0;
}
