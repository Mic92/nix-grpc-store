#pragma once
// Reads lines from a file descriptor in blocks. nix::readLine() does one
// read() per byte.

#include <cerrno>
#include <concepts>
#include <cstddef>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <nix/util/error.hh>
#include <unistd.h>

namespace nixgrpc {

struct LineTooLong : nix::Error
{
    using nix::Error::Error;
};

// Returns the number of bytes read, 0 at end of file.
struct DescriptorRead
{
    int descriptor;

    auto operator()(std::span<char> into) const -> std::size_t
    {
        for (;;) {
            auto const got = ::read(descriptor, into.data(), into.size());
            if (got >= 0) {
                return static_cast<std::size_t>(got);
            }
            if (errno != EINTR) {
                throw nix::SysError("reading a line");
            }
        }
    }
};

template<std::invocable<std::span<char>> Read>
class LineReader
{
public:
    LineReader(Read read, std::size_t maxLine)
        : read(std::move(read))
        , maxLine(maxLine)
    {
    }

    // Returns the next line without the newline, or nullopt at end of input.
    // Throws LineTooLong if a line exceeds maxLine bytes.
    auto next() -> std::optional<std::string>
    {
        std::string line;
        for (;;) {
            auto const unread = std::string_view(buf.data(), filled).substr(pos);
            auto const newline = unread.find('\n');
            auto const part = unread.substr(0, newline);
            if (part.size() > maxLine - line.size()) {
                throw LineTooLong("a line is longer than %d bytes", maxLine);
            }
            line.append(part);
            if (newline != std::string_view::npos) {
                pos += newline + 1;
                return line;
            }
            pos = 0;
            filled = read(std::span<char>(buf));
            if (filled == 0) {
                return std::nullopt;
            }
        }
    }

private:
    static constexpr std::size_t kBlock = 1U << 16U;

    Read read;
    std::size_t maxLine;
    std::vector<char> buf = std::vector<char>(kBlock);
    std::size_t pos = 0;
    std::size_t filled = 0;
};

} // namespace nixgrpc
