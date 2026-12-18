#include <algorithm>
#include <cassert>
#include <cstddef>
#include <functional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <nix/util/file-descriptor.hh>

#include "line-reader.hh"

namespace {

constexpr std::size_t kMaxLine = 1U << 20U;

// Returns one chunk per read, truncated to the buffer size.
struct Chunks
{
    std::vector<std::string> chunks;
    std::size_t reads = 0;

    auto operator()(std::span<char> into) -> std::size_t
    {
        reads++;
        if (chunks.empty()) {
            return 0;
        }
        auto & front = chunks.front();
        auto const count = std::min(into.size(), front.size());
        std::copy_n(front.begin(), count, into.begin());
        front.erase(0, count);
        if (front.empty()) {
            chunks.erase(chunks.begin());
        }
        return count;
    }
};

void linesSpanReads()
{
    Chunks source{.chunks = {"ab\ncd", "e\n\nf", "g\nrest"}};
    nixgrpc::LineReader reader(std::ref(source), kMaxLine);
    assert(reader.next() == "ab");
    assert(reader.next() == "cde");
    assert(reader.next() == std::string());
    assert(reader.next() == "fg");
    assert(!reader.next());
}

// A failed push produced ack lines of several megabytes.
void longLineTakesFewReads()
{
    constexpr std::size_t kPipe = 4096;
    Chunks source{.chunks = {std::string(kMaxLine, 'x') + "\n"}};
    nixgrpc::LineReader reader(std::ref(source), kMaxLine);
    assert(reader.next() == std::string(kMaxLine, 'x'));
    assert(source.reads <= kMaxLine / kPipe);
}

void tooLongLineThrows()
{
    Chunks source{.chunks = {std::string(kMaxLine + 1, 'x') + "\n"}};
    nixgrpc::LineReader reader(std::ref(source), kMaxLine);
    bool tooLong = false;
    try {
        reader.next();
    } catch (nixgrpc::LineTooLong &) {
        tooLong = true;
    }
    assert(tooLong);
}

void readsDescriptor()
{
    nix::Pipe pipe;
    pipe.create();
    nix::writeFull(pipe.writeSide.get(), std::string_view("one\ntwo\n"));
    pipe.writeSide.close();
    nixgrpc::LineReader reader(nixgrpc::DescriptorRead{pipe.readSide.get()}, kMaxLine);
    assert(reader.next() == "one");
    assert(reader.next() == "two");
    assert(!reader.next());
}

} // namespace

auto main() -> int
try {
    linesSpanReads();
    longLineTakesFewReads();
    tooLongLineThrows();
    readsDescriptor();
    return 0;
} catch (...) {
    return 1;
}
