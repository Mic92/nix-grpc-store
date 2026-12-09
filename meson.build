project('nix-grpc-store', 'cpp',
  version : files('.version'),
  default_options : ['cpp_std=c++23'],
)

# --- dependencies -----------------------------------------------------------

grpc_dep     = dependency('grpc++')
protobuf_dep = dependency('protobuf')
zstd_dep     = dependency('libzstd')
threads_dep  = dependency('threads')
openssl_dep  = dependency('libcrypto')
ssl_dep      = dependency('libssl')

# src/client is rebuilt for every supported Nix release. The daemon is not.
build_server = get_option('components') == 'all'

if build_server
  prometheus_dep = [dependency('prometheus-cpp-core'), dependency('prometheus-cpp-pull')]
  # Already in the closure via protobuf/gRPC. The scheduler uses them for its
  # hash maps.
  absl_dep = [dependency('absl_flat_hash_map'), dependency('absl_hash'), dependency('absl_synchronization')]
endif
cxx = meson.get_compiler('cpp')
# Lock annotations (dispatcher.hh, sched-reactor.hh) are checked by clang and
# ignored by GCC.
add_project_arguments(cxx.get_supported_arguments(['-Werror=thread-safety']), language : 'cpp')
# GCC's precompiled headers take 1.3 GB each and did not lower the memory of
# the units that use them. Clang's take 0.6 GB and save about a quarter of the
# compile time, and -fpch-instantiate-templates instantiates the templates
# once, in the PCH.
do_pch = cxx.get_id() == 'clang'
if do_pch
  add_project_arguments('-fpch-instantiate-templates', language : 'cpp')
endif
# Under ASan abseil's headers switch flat_hash_map to a different layout than
# the prebuilt libabsl was compiled with; keep them in agreement. (UBSan
# builds need clang: GCC rejects a constexpr in abseil's hash_policy_traits.h.)
if get_option('b_sanitize').contains('address')
  # Same for protobuf >= 36's default-instance placement.
  add_project_arguments('-DNDEBUG_SANITIZER', '-DPROTOBUF_MESSAGE_GLOBALS_TEMPORARY_OPTOUT', language : 'cpp')
endif
# See src/macro-compat.hh: gRPC has to be parsed before nix/util/error.hh.
add_project_arguments('-include', meson.current_source_dir() / 'src' / 'macro-compat.hh', language : 'cpp')

nix_store_dep = dependency('nix-store')
nix_util_dep  = dependency('nix-util')

if build_server
  # glibc malloc stalls the scheduler for 5-40 ms consolidating its heap after
  # ~10^6 small frees (dispatcher-bench firehose). jemalloc keeps every call
  # under 1 ms. Nix itself links it too.
  jemalloc_dep = dependency('jemalloc')
  # niks3 /present over HTTPS, niks3 push acks as JSON lines.
  curl_dep = dependency('libcurl')
  json_dep = dependency('nlohmann_json')
  # GetBuildLog decompresses .bz2 build logs.
  bz2_dep = cxx.find_library('bz2')
  # Header-only and ships only a cmake config. The include path finds it.
  cxx.check_header('jwt-cpp/traits/nlohmann-json/defaults.h', required: true)
endif

# Pre-release versions look like "2.35pre20260619_f8bb823a".
nix_ver = nix_store_dep.version().split('.')
nix_ver_minor = nix_ver[1].split('pre')[0]
# Same rule Nix uses for its SONAME, so the loader can check whether the
# host already has exactly these libraries mapped.
nix_soversion = nix_store_dep.version().split('+')[0].split('pre')[0]

# Store::addTempRoots (NixOS/nix 011dcfe3f) is younger than substituter.hh,
# so 2.36pre forks between the two have only the single-path virtual.
has_add_temp_roots = cxx.compiles('''
#include <nix/store/store-api.hh>
void f(nix::Store & s) { s.addTempRoots({}); }
''', dependencies : [nix_store_dep, nix_util_dep], name : 'Store::addTempRoots')

# Version macros for src/nix-compat.hh.
nix_compat_args = [
  '-DNIX_COMPAT_VERSION_MAJOR=' + nix_ver[0],
  '-DNIX_COMPAT_VERSION_MINOR=' + nix_ver_minor,
  '-DNIX_COMPAT_HAS_ADD_TEMP_ROOTS=' + (has_add_temp_roots ? '1' : '0'),
]

# --- protobuf / gRPC codegen -----------------------------------------------

protoc          = find_program('protoc')
grpc_cpp_plugin = find_program('grpc_cpp_plugin')

proto_dir = meson.current_source_dir() / 'proto'

gen = custom_target('nix_remote_proto',
  output : [
    'nix_remote.pb.cc',        'nix_remote.pb.h',
    'nix_remote.grpc.pb.cc',   'nix_remote.grpc.pb.h',
  ],
  command : [
    protoc,
    '--proto_path=' + proto_dir,
    '--cpp_out=@OUTDIR@',
    '--grpc_out=@OUTDIR@',
    '--plugin=protoc-gen-grpc=' + grpc_cpp_plugin.full_path(),
    # protoc needs the file name to be a suffix of a --proto_path entry, so we
    # cannot use @INPUT@ (which meson turns into a build-dir-relative path).
    'nix_remote.proto',
  ],
  depend_files : 'proto/nix_remote.proto',
)

if build_server
  eds_gen = custom_target('eds_proto',
    output : [
      'eds.pb.cc',        'eds.pb.h',
      'eds.grpc.pb.cc',   'eds.grpc.pb.h',
    ],
    command : [
      protoc,
      '--proto_path=' + proto_dir,
      '--cpp_out=@OUTDIR@',
      '--grpc_out=@OUTDIR@',
      '--plugin=protoc-gen-grpc=' + grpc_cpp_plugin.full_path(),
      'eds.proto',
    ],
    depend_files : 'proto/eds.proto',
  )
endif

gen_inc = include_directories('.')
src_inc = include_directories('src')

# ld.bfd needs ~70 s per binary for gRPC's ~100 abseil DSOs, mold ~1 s.
if host_machine.system() == 'linux' and find_program('mold', required : false).found()
  add_project_link_arguments('-fuse-ld=mold', language : 'cpp')
endif

common_deps = [grpc_dep, protobuf_dep, zstd_dep, threads_dep]

# --- client plugin ----------------------------------------------------------

# Compile against the Nix headers only. The symbols resolve at dlopen() time
# from the host `nix` process, avoiding a second copy of the Nix libraries.
nix_header_deps = [
  nix_store_dep.partial_dependency(compile_args : true, includes : true),
  nix_util_dep.partial_dependency(compile_args : true, includes : true),
]
if host_machine.system() == 'darwin'
  plugin_link_args = ['-Wl,-undefined,dynamic_lookup']
  module_suffix = 'dylib'
else
  plugin_link_args = ['-Wl,--unresolved-symbols=ignore-all']
  module_suffix = 'so'
endif

client_plugin = shared_module('nix-grpc-store',
  sources : ['src/client/store.cc', 'src/client/build.cc', 'src/client/transfer.cc', 'src/client/channel.cc', gen],
  include_directories : [gen_inc, src_inc],
  cpp_pch : do_pch ? ['pch/client_pch.hh'] : [],
  # nix_plugin_entry() skips registering the store when the running Nix
  # version differs from the one the plugin was built against.
  cpp_args : nix_compat_args + ['-DNIX_GRPC_BUILT_AGAINST_NIX="' + nix_store_dep.version() + '"'],
  dependencies : common_deps + nix_header_deps + [openssl_dep],
  link_args : plugin_link_args,
  name_prefix : '',
  install : true,
  install_dir : get_option('libdir') / 'nix' / 'nix-grpc-store-versions' / nix_soversion,
)

# Loaded via nix.conf `plugin-files`. It dlopen()s the build matching the
# running Nix from the versions directory above, so merged installs of
# several builds support all of their Nix versions.

shared_module('nix-grpc-store-loader',
  sources : ['src/client/plugin-loader.cc'],
  cpp_args : ['-DNIX_GRPC_MODULE_SUFFIX="' + module_suffix + '"'],
  dependencies : dependency('dl'),
  link_args : plugin_link_args,
  name_prefix : '',
  install : true,
  install_dir : get_option('libdir') / 'nix' / 'plugins',
)

# --- server and tests -------------------------------------------------------

if build_server

  # The scheduler and the worker's side of its protocol, without gRPC. The
  # daemon, the tests and dispatcher-bench share it.
  dispatcher_lib = static_library('nix-grpc-dispatcher',
    sources : ['src/daemon/dispatcher.cc', 'src/daemon/builder.cc', gen[0], gen[1]],
    include_directories : [gen_inc, src_inc],
    dependencies : [protobuf_dep, nix_util_dep] + prometheus_dep + absl_dep,
  )
  dispatcher_dep = declare_dependency(
    link_with : dispatcher_lib,
    sources : [gen[1]],  # users include nix_remote.pb.h, order them after protoc
    include_directories : [gen_inc, src_inc, include_directories('src/daemon')],
    dependencies : [protobuf_dep, nix_util_dep] + prometheus_dep + absl_dep,
  )

  daemon_sources = [
    'src/daemon/main.cc',
    'src/client/channel.cc',
    'src/daemon/elector.cc',
    'src/daemon/auth.cc',
    'src/daemon/backend.cc',
    'src/daemon/coordinator.cc',
    'src/daemon/eds.cc',
    'src/daemon/options.cc',
    'src/daemon/tunnel.cc',
    'src/daemon/tunnels.cc',
    'src/daemon/takeover.cc',
    {'darwin': 'src/daemon/sandbox-darwin.cc', 'linux': 'src/daemon/sandbox-linux.cc'}.get(host_machine.system(), 'src/daemon/sandbox-unsupported.cc'),
  ] + (host_machine.system() == 'darwin' ? ['src/daemon/sbpl.cc'] : [])

  daemon_exe = executable('nix-grpc-daemon',
    sources : daemon_sources + [gen, eds_gen],
    include_directories : [gen_inc, src_inc],
    cpp_pch : do_pch ? ['pch/daemon_pch.hh'] : [],
    cpp_args : nix_compat_args + ['-DNIX_GRPC_VERSION="' + meson.project_version() + '"'],
    # nix-store has the native QueryValidPaths / AddMultipleToStore handlers.
    dependencies : common_deps + prometheus_dep + [dispatcher_dep, nix_util_dep, nix_store_dep, curl_dep, json_dep, openssl_dep, ssl_dep, jemalloc_dep, bz2_dep],
    install : true,
  )

  dispatcher_bench = executable('dispatcher-bench',
    sources : ['tests/dispatcher-bench.cc'],
    include_directories : [include_directories('src/client')],
    dependencies : [dispatcher_dep, jemalloc_dep],
  )
  benchmark('dispatcher', dispatcher_bench, args : ['large'], timeout : 300)

  # Same Dispatcher behind the real gRPC service on loopback.
  scheduler_grpc_bench = executable('scheduler-grpc-bench',
    sources : ['tests/scheduler-grpc-bench.cc', gen[2], gen[3]],
    dependencies : [dispatcher_dep, grpc_dep, jemalloc_dep],
  )
  benchmark('scheduler-grpc', scheduler_grpc_bench, args : ['seconds=3'], timeout : 60)

  # --- tests ------------------------------------------------------------------

  test('plugin-loader', executable('plugin-loader-test',
    sources : ['tests/plugin-loader-test.cc'],
    include_directories : [src_inc],
    cpp_args : ['-UNDEBUG'],
  ))

  farm_client_test = executable('farm-client-test',
    sources : ['tests/farm-client-test.cc'],
    include_directories : [src_inc, include_directories('src/daemon')],
    cpp_args : nix_compat_args,
    dependencies : [nix_util_dep, nix_store_dep, curl_dep, json_dep, threads_dep],
  )
  test('farm-client', find_program('tests/farm-client-test.sh'),
    args : [farm_client_test, files('tests/farm-mock.py')],
    timeout : 60,
  )

  oidc_test = executable('oidc-test',
    sources : ['tests/oidc-test.cc'],
    include_directories : [src_inc, include_directories('src/daemon')],
    dependencies : [nix_util_dep, curl_dep, json_dep, openssl_dep, grpc_dep, threads_dep],
  )
  test('oidc', find_program('tests/oidc-test.sh'), args : [oidc_test], timeout : 60)

  test('http', executable('http-test',
    sources : ['tests/http-test.cc'],
    include_directories : [src_inc],
    dependencies : [nix_util_dep, curl_dep, json_dep, threads_dep],
    cpp_args : ['-UNDEBUG'],
  ))

  test('scheduler', executable('scheduler-test',
    sources : ['tests/scheduler-test.cc'],
    include_directories : [src_inc, include_directories('src/daemon')],
    dependencies : [nix_util_dep] + absl_dep,
    cpp_args : ['-UNDEBUG'],
  ))

  test('dispatcher', executable('dispatcher-test',
    sources : ['tests/dispatcher-test.cc'],
    include_directories : [include_directories('src/client')],
    dependencies : [dispatcher_dep, jemalloc_dep],
    cpp_args : ['-UNDEBUG'],
  ))

  test('farm-sim', executable('farm-sim-test',
    sources : ['tests/farm-sim-test.cc'],
    dependencies : [dispatcher_dep, jemalloc_dep],
    cpp_args : ['-UNDEBUG'],
  ), timeout : 120)

  test('builder', executable('builder-test',
    sources : ['tests/builder-test.cc'],
    dependencies : [dispatcher_dep],
    cpp_args : ['-UNDEBUG'],
  ))

  test('sbpl', executable('sbpl-test',
    sources : ['tests/sbpl-test.cc', 'src/daemon/sbpl.cc'],
    include_directories : [src_inc, include_directories('src/daemon')],
    dependencies : common_deps,
    cpp_args : ['-UNDEBUG'],
  ))

  if host_machine.system() == 'linux'
    test('sandbox', executable('sandbox-test',
      sources : ['tests/sandbox-test.cc', 'src/daemon/sandbox-linux.cc'],
      include_directories : [src_inc, include_directories('src/daemon')],
      dependencies : [nix_util_dep],
      cpp_args : ['-UNDEBUG'],
    ))

    test('takeover', executable('takeover-test',
      sources : ['tests/takeover-test.cc', 'src/daemon/takeover.cc'],
      include_directories : [src_inc, include_directories('src/daemon')],
      dependencies : [nix_util_dep, grpc_dep],
      cpp_args : ['-UNDEBUG'],
    ))
  endif

  test('take-over-option', executable('take-over-option-test',
    sources : ['tests/take-over-option-test.cc', 'src/daemon/options.cc', 'src/daemon/tunnel.cc', 'src/daemon/tunnels.cc'],
    include_directories : [src_inc, include_directories('src/daemon')],
    dependencies : [nix_util_dep, nix_store_dep, grpc_dep, threads_dep, openssl_dep, ssl_dep, curl_dep, json_dep],
    cpp_args : nix_compat_args + ['-UNDEBUG'],
  ))

  test('acl', executable('acl-test',
    sources : ['tests/acl-test.cc'],
    include_directories : [src_inc, include_directories('src/daemon')],
    dependencies : [nix_util_dep],
    cpp_args : ['-UNDEBUG'],
  ))

  test('build-log', executable('build-log-test',
    sources : ['tests/build-log-test.cc'],
    include_directories : [src_inc],
    cpp_args : nix_compat_args + ['-UNDEBUG'],
    dependencies : [nix_util_dep, nix_store_dep],
  ))

  test('xfcc', executable('xfcc-test',
    sources : ['tests/xfcc-test.cc'],
    include_directories : [src_inc, include_directories('src/daemon')],
    dependencies : [grpc_dep],
    cpp_args : ['-UNDEBUG'],
  ))

  test('log-spill', executable('log-spill-test',
    sources : ['tests/log-spill-test.cc'],
    include_directories : [src_inc, include_directories('src/daemon')],
    dependencies : [threads_dep],
    cpp_args : ['-UNDEBUG'],
  ))

  test('push', executable('push-test',
    sources : ['tests/push-test.cc'],
    include_directories : [src_inc, include_directories('src/daemon')],
    dependencies : [nix_store_dep, nix_util_dep, json_dep, curl_dep, threads_dep],
    cpp_args : ['-UNDEBUG'],
  ))

  local_store_test = executable('local-store-test',
    sources : ['tests/local-store-test.cc', gen],
    include_directories : [gen_inc, src_inc, include_directories('src/daemon')],
    dependencies : common_deps + [nix_store_dep, nix_util_dep],
    cpp_args : nix_compat_args + ['-UNDEBUG'],
  )
  test('local-store', local_store_test)

  test('tunnel', executable('tunnel-test',
    sources : ['tests/tunnel-test.cc', 'src/daemon/tunnel.cc', 'src/daemon/tunnels.cc'],
    include_directories : [src_inc, include_directories('src/daemon')],
    dependencies : [nix_util_dep, grpc_dep, threads_dep, openssl_dep, ssl_dep],
    cpp_args : ['-UNDEBUG'],
  ))
  test('daemon-probe', executable('daemon-probe-test',
    sources : ['tests/daemon-probe-test.cc'],
    include_directories : [src_inc, include_directories('src/daemon')],
    dependencies : [nix_util_dep, threads_dep],
    cpp_args : ['-UNDEBUG'],
  ))

  test('upload-spool', executable('upload-spool-test',
    sources : ['tests/upload-spool-test.cc'],
    include_directories : [src_inc, include_directories('src/daemon')],
    dependencies : [nix_util_dep, threads_dep],
    cpp_args : ['-UNDEBUG'],
  ))

  test('nar-fetcher', executable('nar-fetcher-test',
    sources : ['tests/nar-fetcher-test.cc', gen],
    include_directories : [gen_inc, src_inc, include_directories('src/client')],
    cpp_args : nix_compat_args + ['-UNDEBUG'],
    dependencies : common_deps + [nix_store_dep, nix_util_dep],
  ), timeout : 30)

  test('executor', executable('executor-test',
    sources : ['tests/executor-test.cc'],
    include_directories : [src_inc, include_directories('src/client')],
    cpp_args : ['-UNDEBUG'],
  ))

  test('retry', executable('retry-test',
    sources : ['tests/retry-test.cc'],
    include_directories : [src_inc, include_directories('src/client')],
    cpp_args : ['-UNDEBUG'],
    dependencies : [grpc_dep],
  ))

  test('call', executable('call-test',
    sources : ['tests/call-test.cc', gen],
    include_directories : [gen_inc, src_inc, include_directories('src/client')],
    cpp_args : nix_compat_args + ['-UNDEBUG'],
    dependencies : common_deps + [nix_store_dep, nix_util_dep],
  ), timeout : 30)

  test('top-down', executable('top-down-test',
    sources : ['tests/top-down-test.cc'],
    include_directories : [src_inc],
    cpp_args : ['-UNDEBUG'],
  ))

  test('upload-claims', executable('upload-claims-test',
    sources : ['tests/upload-claims-test.cc'],
    include_directories : [src_inc, include_directories('src/daemon')],
    dependencies : [threads_dep],
    cpp_args : ['-UNDEBUG'],
  ))

  # These start the daemon itself, on ports it picks (tests/testdaemon.py).
  # -B: importing the helper writes no bytecode into the source tree.
  python = find_program('python3')
  test('startup-line', python, args : ['-B', files('tests/startup-line-test.py'), daemon_exe], timeout : 180)
  # Each waits for the keepalive's ping and then for the drop, about 80 s.
  keepalive_test = ['-B', files('tests/keepalive-test.py')]
  test('keepalive-daemon', python, args : keepalive_test + ['daemon', daemon_exe], timeout : 360)
  test('keepalive-builder', python, args : keepalive_test + ['builder', daemon_exe], timeout : 360)
  # The plugin as nix loads it, with one store query.
  plugin_client = executable('plugin-client',
    sources : ['tests/plugin-client.cc'],
    dependencies : common_deps + [nix_store_dep, nix_util_dep, dependency('dl')],
  )
  test('keepalive-client', python, args : keepalive_test + ['client', plugin_client, client_plugin], timeout : 360)
  test('listen', python, args : ['-B', files('tests/listen-test.py'), daemon_exe], timeout : 180)
  # A test does not wait for good on a daemon that never logs its startup line.
  test('testdaemon-bound', python, args : ['-B', files('tests/testdaemon-bound-test.py')], timeout : 120)
  # The tests' greeter is done before their interpreter finalizes, or a
  # traceback it is still writing aborts a test that passed.
  test('testdaemon', python, args : ['-B', files('tests/testdaemon-test.py')], timeout : 60)
  # The build that only a vanished client wanted ends, and is not placed again.
  test('client-gone', python, args : ['-B', files('tests/client-gone-test.py'), daemon_exe], timeout : 360)
  # A placement nobody claims whose outputs the node's store has is settled
  # from that store by the daemon's own thread, while its client still waits.
  test('built-here', python, args : ['-B', files('tests/built-here-test.py'), daemon_exe, local_store_test], timeout : 120)
  # A client waiting on its Schedule stream notices a partition by its own
  # pings, which get it no GOAWAY too_many_pings, and a store query they cut
  # off is asked again.
  keepalive_client = executable('keepalive-client',
    sources : ['tests/keepalive-client.cc', 'src/client/channel.cc', gen],
    include_directories : [gen_inc, src_inc, include_directories('src/client')],
    cpp_args : nix_compat_args,
    dependencies : common_deps + [nix_store_dep, nix_util_dep, openssl_dep],
  )
  test('client-keepalive', python,
    args : ['-B', files('tests/client-keepalive-test.py'), daemon_exe, keepalive_client, plugin_client, client_plugin],
    timeout : 360,
  )
endif

# --- fuzzers ----------------------------------------------------------------

# Built only with -Dfuzzers=true (requires clang for libFuzzer).
# Run them with scripts/fuzz.sh.
if get_option('fuzzers')
  foreach name : ['zstd-reader', 'tunnel-pump', 'import-paths', 'build-log', 'nar-frames', 'wire', 'acl', 'xfcc']
    executable('fuzz-' + name,
      sources : ['fuzz' / name + '.cc', 'fuzz/support.cc', gen],
      include_directories : [gen_inc, src_inc],
      cpp_args : nix_compat_args + ['-fsanitize=fuzzer'],
      link_args : ['-fsanitize=fuzzer'],
      dependencies : common_deps + [nix_util_dep, nix_store_dep],
    )
  endforeach
  executable('fuzz-gen-seeds',
    sources : ['fuzz/gen-seeds.cc', gen],
    include_directories : [gen_inc, src_inc],
    cpp_args : nix_compat_args,
    dependencies : common_deps + [nix_util_dep, nix_store_dep],
  )
endif
