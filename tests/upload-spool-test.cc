#include <cassert>
#include <cstddef>
#include <string>
#include <vector>

#include <nix/util/serialise.hh>
#include <sys/resource.h>

#include "upload-spool.hh"

namespace {

constexpr rlim_t kDescriptorLimit = 32;

auto readBack(nix::Source & reader, std::size_t size) -> std::string
{
    std::string content(size, '\0');
    reader(content.data(), content.size());
    return content;
}

void manyNarsNeedOneDescriptor()
{
    rlimit limit{};
    assert(getrlimit(RLIMIT_NOFILE, &limit) == 0);
    limit.rlim_cur = kDescriptorLimit;
    assert(setrlimit(RLIMIT_NOFILE, &limit) == 0);

    constexpr int kNars = 200;
    nixgrpc::NarSpool spool;
    std::vector<nixgrpc::SpoolRange> nars;
    for (int i = 0; i < kNars; i++) {
        std::string const content = "nar-" + std::to_string(i) + std::string(i, 'x');
        nix::StringSource source(content);
        nars.push_back(spool.add(source, content.size()));
    }
    for (int i = kNars - 1; i >= 0; i--) {
        std::string const content = "nar-" + std::to_string(i) + std::string(i, 'x');
        auto reader = spool.reader(nars.at(i));
        assert(readBack(reader, content.size()) == content);
    }
}

void discardedBytesAreNotKept()
{
    nixgrpc::NarSpool spool;
    std::string const skipped(1000, 's');
    nix::StringSource skip(skipped);
    nixgrpc::NarSpool::discard(skip, skipped.size());
    assert(skip.drain().empty());

    std::string const kept = "kept";
    nix::StringSource source(kept);
    auto reader = spool.reader(spool.add(source, kept.size()));
    assert(readBack(reader, kept.size()) == kept);
}

// The buffer must not contain bytes of the next NAR.
void readerStopsAtItsRange()
{
    nixgrpc::NarSpool spool;
    std::string const first = "first";
    std::string const second(100, 'n');
    nix::StringSource firstSource(first);
    nix::StringSource secondSource(second);
    auto const range = spool.add(firstSource, first.size());
    spool.add(secondSource, second.size());

    auto reader = spool.reader(range);
    std::string got;
    for (std::size_t i = 0; i < first.size(); i++) {
        got += readBack(reader, 1);
    }
    assert(got == first);
    bool tooLong = false;
    try {
        readBack(reader, 1);
    } catch (nixgrpc::NarTooLong &) {
        tooLong = true;
    }
    assert(tooLong);
}

} // namespace

auto main() -> int
try {
    manyNarsNeedOneDescriptor();
    discardedBytesAreNotKept();
    readerStopsAtItsRange();
    return 0;
} catch (...) {
    return 1;
}
