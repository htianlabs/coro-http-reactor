#ifndef CORO_HTTP_HTTP_PARSER_HPP_
#define CORO_HTTP_HTTP_PARSER_HPP_

#include <array>
#include <cctype>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace coro_http {

inline constexpr std::size_t kMaxInlineHeaders = 24;
inline constexpr std::size_t kMaxHeaderSectionBytes = 16 * 1024;

struct HeaderView {
    std::string_view name;
    std::string_view value;
};

/// Zero-heap-allocation HTTP/1.1 request view slicing directly into the connection ring/read buffer.
struct HttpRequestView {
    std::string_view method{};
    std::string_view path{};
    std::string_view query{};
    std::string_view version{};
    std::array<HeaderView, kMaxInlineHeaders> headers{};
    std::size_t header_count{0};
    std::string_view body{};
    std::size_t total_consumed_bytes{0};
    bool keep_alive{true};

    [[nodiscard]] std::optional<std::string_view> header(std::string_view key) const noexcept {
        for (std::size_t i = 0; i < header_count; ++i) {
            if (iequals_ascii(headers[i].name, key)) {
                return headers[i].value;
            }
        }
        return std::nullopt;
    }

    [[nodiscard]] static bool iequals_ascii(std::string_view a, std::string_view b) noexcept {
        if (a.size() != b.size()) {
            return false;
        }
        for (std::size_t i = 0; i < a.size(); ++i) {
            const auto ca = static_cast<unsigned char>(a[i]);
            const auto cb = static_cast<unsigned char>(b[i]);
            if (std::tolower(ca) != std::tolower(cb)) {
                return false;
            }
        }
        return true;
    }
};

enum class ParseStatus {
    complete,
    incomplete,
    bad_request,
    headers_too_large
};

struct ParseOutcome {
    ParseStatus status{ParseStatus::incomplete};
    HttpRequestView request{};
};

[[nodiscard]] inline std::string_view trim_ows(std::string_view s) noexcept {
    while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) {
        s.remove_prefix(1);
    }
    while (!s.empty() && (s.back() == ' ' || s.back() == '\t')) {
        s.remove_suffix(1);
    }
    return s;
}

/// Zero-allocation incremental HTTP/1.1 request parser supporting pipelined Keep-Alive frames.
[[nodiscard]] inline ParseOutcome parse_http11_request(std::string_view buf) noexcept {
    const std::size_t hdr_end = buf.find("\r\n\r\n");
    if (hdr_end == std::string_view::npos) {
        if (buf.size() > kMaxHeaderSectionBytes) {
            return ParseOutcome{ParseStatus::headers_too_large, {}};
        }
        return ParseOutcome{ParseStatus::incomplete, {}};
    }
    if (hdr_end > kMaxHeaderSectionBytes) {
        return ParseOutcome{ParseStatus::headers_too_large, {}};
    }

    const std::string_view head = buf.substr(0, hdr_end);
    const std::size_t req_line_end = head.find("\r\n");
    const std::string_view req_line =
        (req_line_end == std::string_view::npos) ? head : head.substr(0, req_line_end);

    const std::size_t sp1 = req_line.find(' ');
    if (sp1 == std::string_view::npos || sp1 == 0) {
        return ParseOutcome{ParseStatus::bad_request, {}};
    }
    const std::size_t sp2 = req_line.find(' ', sp1 + 1);
    if (sp2 == std::string_view::npos || sp2 == sp1 + 1) {
        return ParseOutcome{ParseStatus::bad_request, {}};
    }

    HttpRequestView req{};
    req.method = req_line.substr(0, sp1);
    const std::string_view raw_target = req_line.substr(sp1 + 1, sp2 - (sp1 + 1));
    req.version = req_line.substr(sp2 + 1);

    if (req.version != "HTTP/1.1" && req.version != "HTTP/1.0") {
        return ParseOutcome{ParseStatus::bad_request, {}};
    }
    req.keep_alive = (req.version == "HTTP/1.1");

    const std::size_t qpos = raw_target.find('?');
    if (qpos == std::string_view::npos) {
        req.path = raw_target;
    } else {
        req.path = raw_target.substr(0, qpos);
        req.query = raw_target.substr(qpos + 1);
    }
    if (req.path.empty() || req.path.front() != '/') {
        return ParseOutcome{ParseStatus::bad_request, {}};
    }

    std::size_t content_length = 0;
    if (req_line_end != std::string_view::npos) {
        std::size_t pos = req_line_end + 2;
        while (pos < head.size()) {
            const std::size_t next_crlf = head.find("\r\n", pos);
            const std::string_view line = (next_crlf == std::string_view::npos)
                                              ? head.substr(pos)
                                              : head.substr(pos, next_crlf - pos);
            if (!line.empty()) {
                const std::size_t colon = line.find(':');
                if (colon == std::string_view::npos || colon == 0) {
                    return ParseOutcome{ParseStatus::bad_request, {}};
                }
                const std::string_view name = line.substr(0, colon);
                const std::string_view val = trim_ows(line.substr(colon + 1));

                if (req.header_count >= kMaxInlineHeaders) {
                    return ParseOutcome{ParseStatus::headers_too_large, {}};
                }
                req.headers[req.header_count++] = HeaderView{name, val};

                if (HttpRequestView::iequals_ascii(name, "Content-Length")) {
                    std::size_t parsed_len = 0;
                    const auto [ptr, ec] =
                        std::from_chars(val.data(), val.data() + val.size(), parsed_len);
                    if (ec != std::errc{} || ptr != val.data() + val.size()) {
                        return ParseOutcome{ParseStatus::bad_request, {}};
                    }
                    content_length = parsed_len;
                } else if (HttpRequestView::iequals_ascii(name, "Connection")) {
                    if (HttpRequestView::iequals_ascii(val, "close")) {
                        req.keep_alive = false;
                    } else if (HttpRequestView::iequals_ascii(val, "keep-alive")) {
                        req.keep_alive = true;
                    }
                }
            }
            if (next_crlf == std::string_view::npos) {
                break;
            }
            pos = next_crlf + 2;
        }
    }

    const std::size_t body_offset = hdr_end + 4;
    if (buf.size() < body_offset + content_length) {
        return ParseOutcome{ParseStatus::incomplete, {}};
    }

    req.body = buf.substr(body_offset, content_length);
    req.total_consumed_bytes = body_offset + content_length;
    return ParseOutcome{ParseStatus::complete, req};
}

struct HttpResponse {
    int status_code{200};
    std::string_view status_text{"OK"};
    std::string_view content_type{"application/json"};
    std::string body{};

    [[nodiscard]] std::string serialize(bool keep_alive) const {
        std::string out;
        out.reserve(160 + body.size());
        out.append("HTTP/1.1 ");
        out.append(std::to_string(status_code));
        out.push_back(' ');
        out.append(status_text);
        out.append("\r\nContent-Type: ");
        out.append(content_type);
        out.append("\r\nContent-Length: ");
        out.append(std::to_string(body.size()));
        out.append("\r\nConnection: ");
        out.append(keep_alive ? "keep-alive" : "close");
        out.append("\r\n\r\n");
        out.append(body);
        return out;
    }
};

} // namespace coro_http

#endif // CORO_HTTP_HTTP_PARSER_HPP_
