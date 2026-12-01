// A store query as nix makes it through the grpc:// store: loads the plugin
// as nix loads plugin-files, opens the store and asks QueryValidPaths, then
// again after each line on stdin. One line per query on stdout, written once
// the query returned.
//
// usage: plugin-client <nix-grpc-store plugin> <store URI>

#include <cstddef>
#include <exception>
#include <iostream>
#include <iterator>
#include <span>
#include <string>

#include <dlfcn.h>

#include <nix/store/globals.hh>
#include <nix/store/path.hh>
#include <nix/store/store-api.hh>
#include <nix/store/store-open.hh>
#include <nix/util/error.hh>

namespace {

// Never closed: the store stays registered for the process lifetime.
void loadPlugin(const std::string & plugin)
{
    void * handle = dlopen(plugin.c_str(), RTLD_NOW | RTLD_LOCAL);
    if (handle == nullptr) {
        // NOLINTNEXTLINE(concurrency-mt-unsafe): no other thread loads libraries yet
        throw nix::Error("could not load '%s': %s", plugin, dlerror());
    }
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): dlsym returns void*
    auto entry = reinterpret_cast<void (*)()>(dlsym(handle, "nix_plugin_entry"));
    if (entry == nullptr) {
        throw nix::Error("no nix_plugin_entry in '%s'", plugin);
    }
    entry();
}

// The answer or the error, in one write.
void ask(nix::Store & store, const nix::StorePath & path)
{
    std::string line;
    try {
        line = "answered " + std::to_string(store.queryValidPaths({path}).size());
    } catch (const nix::Error & err) {
        line = "failed " + err.msg();
    }
    std::cout << (line + "\n");
}

} // namespace

auto main(int argc, char ** argv) -> int
try {
    std::span const args(argv, static_cast<size_t>(argc));
    if (args.size() != 3) {
        std::cerr << "usage: plugin-client <nix-grpc-store plugin> <store URI>\n";
        return 2;
    }
    std::string const plugin = *std::next(args.begin());
    std::string const uri = *std::next(args.begin(), 2);
    std::cout << std::unitbuf;
    nix::initLibStore();
    loadPlugin(plugin);
    auto const store = nix::openStore(uri);
    auto const path = store->parseStorePath("/nix/store/00000000000000000000000000000000-plugin-client");
    ask(*store, path);
    std::string request;
    while (std::getline(std::cin, request)) {
        ask(*store, path);
    }
    return 0;
} catch (const std::exception & err) {
    std::cerr << "error: " << err.what() << "\n";
    return 1;
}
