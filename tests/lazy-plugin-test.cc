// The plugin as Nix loads it (libmain/plugin.cc initPlugins: dlopen
// RTLD_LAZY | RTLD_LOCAL, nix_plugin_entry), through the loader, must not map
// gRPC into a process that never opens a grpc:// store: since Nix 2.36 execs
// a fresh daemon worker per connection, every one of them would pay for
// loading it. The store type and its URL parameters must still be there, and
// opening a store must load the gRPC client of the output the plugin was
// mapped from and hand it the parameters.
//
// usage: lazy-plugin-test <plugin> [<link> <target> | other-nix | gone]
// With <link> and <target>, the directory symlink <link> is pointed at
// <target> once the plugin is loaded, as a profile switch would. With
// other-nix the running Nix states another version, and the store type must
// not be there. With gone the plugin's file is removed once it is mapped.

#include <cassert>
#include <cstddef>
#include <filesystem>
#include <iostream>
#include <span>
#include <string>
#include <string_view>

#include <dlfcn.h>
#include <link.h>

#include <nix/store/globals.hh>
#include <nix/store/store-api.hh>
#include <nix/store/store-open.hh>
#include <nix/store/store-reference.hh>
#include <nix/util/error.hh>
#include <nix/util/terminal.hh>

namespace {

// The last mapped object whose path contains `part`, or "".
auto mapped(std::string_view part) -> std::string
{
    std::pair<std::string_view, std::string> search{part, ""};
    dl_iterate_phdr(
        [](dl_phdr_info * info, size_t /*size*/, void * data) -> int {
            auto & [part, found] = *static_cast<std::pair<std::string_view, std::string> *>(data);
            if (info->dlpi_name != nullptr && std::string_view(info->dlpi_name).contains(part)) {
                found = info->dlpi_name;
            }
            return 0;
        },
        &search);
    return search.second;
}

// nixgrpc::lingerSeconds as the scope of the loaded `object` binds it.
auto lingerSecondsOf(const std::string & object) -> void *
{
    void * handle = dlopen(object.c_str(), RTLD_NOW | RTLD_NOLOAD);
    assert(handle != nullptr);
    return dlsym(handle, "_ZN7nixgrpc13lingerSecondsEv");
}

} // namespace

auto main(int argc, char ** argv) -> int
{
    std::span const args(argv, static_cast<size_t>(argc));
    assert(args.size() >= 2 && args.size() <= 4);
    std::string_view const mode = args.size() == 3 ? args[2] : "";
    nix::initLibStore();
    if (mode == "other-nix") {
        nix::nixVersion = "0.0";
    }

    // Never closed, as Nix never closes it.
    void * loader = dlopen(args[1], RTLD_LAZY | RTLD_LOCAL);
    assert(loader != nullptr);
    if (mode == "gone") {
        std::filesystem::remove(args[1]);
    }
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): dlsym returns void*
    reinterpret_cast<void (*)()>(dlsym(loader, "nix_plugin_entry"))();
    if (args.size() == 4) {
        std::filesystem::remove(args[2]);
        std::filesystem::create_directory_symlink(args[3], args[2]);
    }
    if (mode == "other-nix") {
        try {
            static_cast<void>(nix::resolveStoreConfig(nix::StoreReference::parse("grpc://127.0.0.1:1")));
        } catch (const nix::Error &) {
            std::cout << "lazy-plugin-test: ok, no grpc:// store type under another Nix\n";
            return 0;
        }
        std::cerr << "lazy-plugin-test: grpc:// is registered under another Nix\n";
        return 1;
    }

    // The store type and its parameters are there without gRPC.
    auto const config = nix::resolveStoreConfig(
        nix::StoreReference::parse("grpc://127.0.0.1:1?insecure=true&token-file=/nonexistent"));
    for (std::string_view const part : {"libgrpc", "libprotobuf", "nix-grpc-store-impl"}) {
        if (!mapped(part).empty()) {
            std::cerr << "lazy-plugin-test: " << part << " is mapped before a grpc:// store is opened\n";
            return 1;
        }
    }

    // Opening loads the client, which gets the parameters (insecure with a
    // token-file is its error).
    try {
        static_cast<void>(config->openStore());
        assert(false);
    } catch (const nix::Error & err) {
        if (!err.msg().contains("token-file needs TLS")) {
            std::cerr << "lazy-plugin-test: " << nix::filterANSIEscapes(err.msg(), true) << "\n";
            return 1;
        }
    }
    static_cast<void>(nix::openStore("grpc://127.0.0.1:1?insecure=true"));
    // The client reads grpc-linger from the plugin Nix loaded, not from a
    // copy of its own that nix.conf and --option never reached.
    auto const plugin = mapped("/nix-grpc-store.so");
    auto const client = mapped("nix-grpc-store-impl");
    assert(!plugin.empty() && !client.empty());
    if (lingerSecondsOf(client) != lingerSecondsOf(plugin)) {
        std::cerr << "lazy-plugin-test: the client binds another copy of nixgrpc::lingerSeconds\n";
        return 1;
    }
    std::cout << "lazy-plugin-test: ok\n";
    return 0;
}
