#pragma once
// Minimal logfmt emitter for the daemon's access log. One key=value line per
// event on stderr, so journald/Loki can parse it and journalctl stays readable.

#include <array>
#include <chrono>
#include <optional>
#include <span>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <initializer_list>
#include <string>
#include <string_view>
#include <utility>

#include <grpc/grpc_security_constants.h>
#include <grpcpp/grpcpp.h>

#include <nix/util/terminal.hh>

namespace nixgrpc {

// Quote a value if it contains characters that would break key=value parsing.
// Values are plain text: nix colours its messages, the journal wants none.
inline auto logfmtValue(std::string_view raw) -> std::string
{
    auto const plain = nix::filterANSIEscapes(raw, true);
    std::string_view const value = plain;
    bool needsQuotes = value.empty();
    for (char const chr : value) {
        if (chr == ' ' || chr == '"' || chr == '=' || chr == '\\' || chr == '\n') {
            needsQuotes = true;
            break;
        }
    }
    if (!needsQuotes) {
        return std::string(value);
    }
    std::string out;
    out.reserve(value.size() + 2);
    out.push_back('"');
    for (char const chr : value) {
        if (chr == '"' || chr == '\\') {
            out.push_back('\\');
            out.push_back(chr);
        } else if (chr == '\n') {
            out += "\\n";
        } else {
            out.push_back(chr);
        }
    }
    out.push_back('"');
    return out;
}

enum class LogLevel : std::uint8_t { info, debug };

using LogField = std::pair<std::string_view, std::string>;

// Append one logfmt line to `line`: ts=… level=… key=value …
inline void appendLogLine(std::string & line, LogLevel level, std::span<const LogField> fields)
{
    auto const now = std::chrono::system_clock::now();
    auto const secs = std::chrono::system_clock::to_time_t(now);
    std::tm utc{};
    gmtime_r(&secs, &utc);
    std::array<char, sizeof("2000-01-01T00:00:00Z")> timestamp{};
    static_cast<void>(std::strftime(timestamp.data(), timestamp.size(), "%Y-%m-%dT%H:%M:%SZ", &utc));

    line += "ts=";
    line += timestamp.data();
    line += level == LogLevel::debug ? " level=debug" : " level=info";
    for (const auto & [key, value] : fields) {
        line += ' ';
        line += key;
        line += '=';
        line += logfmtValue(value);
    }
    line += '\n';
}

inline void logLine(LogLevel level, std::span<const LogField> fields)
{
    std::string line;
    appendLogLine(line, level, fields);
    // Single write keeps lines from interleaving across handler threads.
    static_cast<void>(std::fputs(line.c_str(), stderr));
}

inline void logLine(LogLevel level, std::initializer_list<LogField> fields)
{
    logLine(level, std::span<const LogField>(fields.begin(), fields.size()));
}

// TLS client identity (x509 CN), or nullopt when the client did not present
// a certificate. Kept optional rather than a "-" sentinel so a certificate
// whose CN is literally "-" (or absent, SAN-only) cannot pose as anonymous.
inline auto clientCommonName(const grpc::ServerContextBase & context) -> std::optional<std::string>
{
    auto const auth = context.auth_context();
    if (!auth || auth->FindPropertyValues(GRPC_X509_PEM_CERT_PROPERTY_NAME).empty()) {
        return std::nullopt;
    }
    auto values = auth->FindPropertyValues(GRPC_X509_CN_PROPERTY_NAME);
    if (values.empty()) {
        return "";
    }
    return std::string{values.front().data(), values.front().size()};
}

// The client certificate's SPIFFE ID. gRPC sets the property only for a
// certificate whose single URI SAN is a well-formed SPIFFE ID.
inline auto clientSpiffeId(const grpc::ServerContextBase & context) -> std::optional<std::string>
{
    auto const auth = context.auth_context();
    if (!auth) {
        return std::nullopt;
    }
    auto const values = auth->FindPropertyValues(GRPC_PEER_SPIFFE_ID_PROPERTY_NAME);
    if (values.size() != 1) {
        return std::nullopt;
    }
    return std::string{values.front().data(), values.front().size()};
}

} // namespace nixgrpc
