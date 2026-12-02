// A logged nix error is plain logfmt: no colour codes, quoting intact.

#include <array>
#include <cassert>
#include <exception>
#include <string>

#include "logfmt.hh"

auto main() -> int
try {
    std::array<nixgrpc::LogField, 1> const fields{{{"error", "\033[31;1merror:\033[0m it \"broke\""}}};
    std::string line;
    nixgrpc::appendLogLine(line, nixgrpc::LogLevel::info, fields);
    assert(!line.contains('\033'));
    assert(line.ends_with(" error=\"error: it \\\"broke\\\"\"\n"));
    return 0;
} catch (std::exception &) {
    return 1;
}
