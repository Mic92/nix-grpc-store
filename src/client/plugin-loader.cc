// Dispatcher plugin loaded via nix.conf `plugin-files`. It loads the build for
// the running Nix from ../nix-grpc-store-versions/<version>/. If there is
// none, it warns and leaves grpc:// stores unregistered. The Nix ABI changes
// with every version, so this file must not use any Nix API.

#include <cstdio>
#include <cstdlib>
#include <dlfcn.h>
#include <filesystem>
#include <string>
#include <system_error>

namespace {

// Mangled name of the std::string nix::nixVersion. It is exported by
// libnixstore, or by the program itself since Nix 2.37.
#ifdef __APPLE__
constexpr const char *kNixVersionSymbol = "_ZN3nix10nixVersionE";
#else
constexpr const char *kNixVersionSymbol = "_ZN3nix10nixVersionB5cxx11E";
#endif

// "2.37.0pre2026_abc" and "2.37.0+1" both give "2.37.0", like nix_soversion in
// meson.build.
auto runningNixVersion() -> std::string {
  const auto *version =
      static_cast<const std::string *>(dlsym(RTLD_DEFAULT, kNixVersionSymbol));
  if (version == nullptr) {
    return {};
  }
  return version->substr(0, version->find_first_of("+p"));
}

// nix::warn() would drag in more of the Nix ABI, so use plain stderr.
void warn(const std::string &message) {
  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg)
  static_cast<void>(std::fprintf(
      stderr, "warning: nix-grpc-store: %s. grpc:// stores are unavailable\n",
      message.c_str()));
}

auto versionsDir() -> std::filesystem::path {
  Dl_info info{};
  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): dladdr needs a data pointer
  if (dladdr(reinterpret_cast<void *>(&versionsDir), &info) == 0 ||
      info.dli_fname == nullptr) {
    return {};
  }
  return std::filesystem::path(info.dli_fname).parent_path().parent_path() /
         "nix-grpc-store-versions";
}

auto pluginForRunningNix() -> std::filesystem::path {
  const auto version = runningNixVersion();
  if (version.empty()) {
    return {};
  }
  return versionsDir() / version / ("nix-grpc-store." NIX_GRPC_MODULE_SUFFIX);
}

} // namespace

extern "C" void nix_plugin_entry() {
  std::filesystem::path plugin;
  // NOLINTNEXTLINE(concurrency-mt-unsafe): plugins are loaded before Nix spawns threads
  if (const char *override = std::getenv("NIX_GRPC_PLUGIN_OVERRIDE")) {
    plugin = override;
  } else {
    plugin = pluginForRunningNix();
  }

  if (plugin.empty() || !std::filesystem::exists(plugin)) {
    warn("no plugin build matching the running Nix in '" +
         versionsDir().string() + "'");
    return;
  }

  // Opened by its resolved path, which no profile switch can change: the
  // plugin loads its gRPC client from beside the file dladdr() names for it,
  // so both come from one output.
  std::error_code error;
  const auto resolved = std::filesystem::canonical(plugin, error);
  if (error) {
    warn("could not load '" + plugin.string() + "': " + error.message());
    return;
  }

  // Leaked on purpose: the plugin stays registered for the process lifetime.
  void *handle = dlopen(resolved.c_str(), RTLD_NOW | RTLD_LOCAL);
  if (handle == nullptr) {
    // NOLINTNEXTLINE(concurrency-mt-unsafe): plugins are loaded before Nix spawns threads
    warn("could not load '" + resolved.string() + "': " + dlerror());
    return;
  }
  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): dlsym returns void*
  auto entry = reinterpret_cast<void (*)()>(dlsym(handle, "nix_plugin_entry"));
  if (entry != nullptr) {
    entry();
  }
}
