#pragma once
// Minimal logfmt emitter for the daemon's access log. One key=value line per
// event on stderr, so journald/Loki can parse it and journalctl stays readable.

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>
#include <span>
#include <cstdint>
#include <cstdlib>
#include <format>
#include <initializer_list>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include <poll.h>
#include <pthread.h>
#include <signal.h> // NOLINT(modernize-deprecated-headers): sigaction is POSIX, not in <csignal>.
#include <unistd.h>

#include <grpc/grpc_security_constants.h>
#include <grpcpp/grpcpp.h>
#include <nix/util/file-descriptor.hh>

namespace nixgrpc {

// Quote a value if it contains characters that would break key=value parsing.
inline auto logfmtValue(std::string_view value) -> std::string
{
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
// The time is UTC by std::chrono's arithmetic, not gmtime_r: glibc takes its
// time-zone lock for that, and a child of fork finds that lock held for good
// if another thread held it at the fork.
inline void appendLogLine(std::string & line, LogLevel level, std::span<const LogField> fields)
{
    line += std::format("ts={:%FT%TZ}", std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now()));
    line += level == LogLevel::debug ? " level=debug" : " level=info";
    for (const auto & [key, value] : fields) {
        line += ' ';
        line += key;
        line += '=';
        line += logfmtValue(value);
    }
    line += '\n';
}

// The log lines for stderr and, once start() has run, the thread that writes
// them: a stderr whose reader holds it up then holds up that thread, and no
// thread that logs. Lines leave in the order they were queued. The queue has
// no bound: while stderr is held up it grows by every line logged.
class StderrLines
{
public:
    // Never destroyed: a static destructor may still log.
    static auto get() -> StderrLines &
    {
        static auto * const lines = new StderrLines; // NOLINT(cppcoreguidelines-owning-memory): never freed
        return *lines;
    }

    // `text` is whole lines, each with its newline. It is written as it
    // is, by its length.
    void add(std::string text)
    {
        {
            std::scoped_lock const lock(mutex);
            if (!running) {
                // No writer, not yet or no more: written by its caller, one
                // write at a time, after every line queued before.
                put(text);
                return;
            }
            lines.push_back(std::move(text));
            ++pushed;
        }
        queued.notify_one();
    }

    // Returns once every line queued before it is written, however long
    // stderr's reader holds it up.
    void flush()
    {
        std::unique_lock lock(mutex);
        drained.wait(lock, [this, target = pushed.load()] -> bool { return written >= target; });
    }

    // Once. A normal exit then writes what is queued before it goes on.
    void start(std::chrono::milliseconds crashGrace)
    {
        std::scoped_lock const lock(mutex);
        progress.create(/*nonBlocking=*/true);
        crashGraceMs = static_cast<int>(crashGrace.count());
        writer = std::thread([this] -> void { write(); });
        running = true;
        static_cast<void>(std::atexit([] -> void { get().close(); }));
    }

    // From a fatal signal's handler: waits for the writer to write what was
    // queued, but only while it writes. A crash must end the process, and
    // stderr's reader can hold the writer up for good, as can a lock the
    // thread that crashed holds. So the wait gives up once `crashGrace`
    // passes with no line written, and a line written starts it anew: a
    // reader that reads on holds the crash up for as long as it reads. What
    // is queued then is lost. While a crash waits, the writer tells of each
    // line it wrote on `progress`. Only lock-free atomics, poll and read,
    // which a signal handler may use.
    void flushOnCrash() noexcept
    {
        crashWaits = true;
        auto const target = pushed.load();
        // NOLINTNEXTLINE(misc-include-cleaner): <poll.h> has them.
        pollfd wrote{.fd = progress.readSide.get(), .events = POLLIN, .revents = 0};
        for (auto last = written.load(); last < target;) {
            auto const ready = ::poll(&wrote, 1, crashGraceMs);
            if (ready < 0 && errno != EINTR) {
                return;
            }
            for (char byte = 0; ::read(wrote.fd, &byte, 1) == 1;) {
            }
            auto const now = written.load();
            if (ready == 0 && now == last) {
                return;
            }
            last = now;
        }
    }

private:
    StderrLines() = default;

    static_assert(std::atomic<uint64_t>::is_always_lock_free && std::atomic<bool>::is_always_lock_free);
    std::atomic<uint64_t> pushed = 0;
    std::atomic<uint64_t> written = 0;
    std::atomic<bool> crashWaits = false;
    int crashGraceMs = 0;
    nix::Pipe progress;

    std::mutex mutex;
    std::condition_variable queued;
    std::condition_variable drained;
    std::deque<std::string> lines;
    bool running = false;
    bool closed = false;
    std::thread writer;

    // With write(2), not stdio: while our stderr's reader holds this up, it
    // holds no lock another writer of stderr would wait for. A line that
    // cannot be written is lost, as fputs loses it.
    static void put(std::string_view text) noexcept
    {
        while (!text.empty()) {
            auto const wrote = ::write(STDERR_FILENO, text.data(), text.size());
            if (wrote < 0 && errno == EINTR) {
                continue;
            }
            if (wrote <= 0) {
                return;
            }
            text.remove_prefix(static_cast<size_t>(wrote));
        }
    }

    void write()
    {
#ifdef __linux__
        static_cast<void>(::pthread_setname_np(::pthread_self(), "stderr-writer"));
#else // macOS names only the calling thread
        static_cast<void>(::pthread_setname_np("stderr-writer"));
#endif
        std::unique_lock lock(mutex);
        for (;;) {
            queued.wait(lock, [this] -> bool { return !lines.empty() || closed; });
            if (lines.empty()) {
                running = false;
                return;
            }
            std::string const text = std::move(lines.front());
            lines.pop_front();
            lock.unlock();
            put(text);
            lock.lock();
            ++written;
            if (crashWaits) {
                char const byte = 0;
                static_cast<void>(::write(progress.writeSide.get(), &byte, 1));
            }
            drained.notify_all();
        }
    }

    void close()
    {
        {
            std::scoped_lock const lock(mutex);
            closed = true;
        }
        queued.notify_all();
        writer.join();
    }
};

// Hands `text`, whole lines each with its newline, to the stderr writer.
inline void logText(std::string text)
{
    StderrLines::get().add(std::move(text));
}

// Emit one logfmt line on stderr. Formatted now, so its time is the event's.
inline void logLine(LogLevel level, std::span<const LogField> fields)
{
    std::string line;
    appendLogLine(line, level, fields);
    logText(std::move(line));
}

inline void logLine(LogLevel level, std::initializer_list<LogField> fields)
{
    logLine(level, std::span<const LogField>(fields.begin(), fields.size()));
}

// Returns once every line logged before it is on stderr. Throws nothing: what
// its callers do next, write a fatal error or end the process, must happen.
inline void flushLog() noexcept
{
    try {
        StderrLines::get().flush();
    } catch (...) { // NOLINT(bugprone-empty-catch): not waited for, lines may be lost
    }
}

// Starts the thread that writes the lines logged from now on; until then
// each is written by its caller. From now on a normal exit writes the lines
// logged before it goes on, and so does one of five fatal signals, while
// they are written: until `crashGrace` passes with no line written. The
// signal then takes its previous action, which is put back: a handler is
// called with the siginfo and context the signal came with, and the
// default action is taken by raising the signal anew, to be delivered as
// the handler returns. Whether a signal was sent or is a fault that would
// recur is not told apart: macOS gives a SIGSEGV sent by kill the si_code
// of a fault. The handler runs on the thread's alternate signal stack where
// it has one (ASan's), so a stack overflow still reaches a previous handler
// that relies on it. Call it once, where a thread may start: the sandbox
// refuses to apply once a second thread runs.
inline void startStderrWriter(std::chrono::milliseconds crashGrace)
{
    StderrLines::get().start(crashGrace);
    static std::array<struct sigaction, NSIG> previous{}; // NOLINT(misc-include-cleaner): <signal.h>
    for (int const sig : {SIGABRT, SIGSEGV, SIGBUS, SIGFPE, SIGILL}) {
        struct sigaction act{};
        act.sa_flags = SA_SIGINFO | SA_ONSTACK;
        act.sa_sigaction = [](int signo, siginfo_t * info, void * context) -> void {
            StderrLines::get().flushOnCrash();
            auto const & before = previous.at(static_cast<size_t>(signo));
            sigaction(signo, &before, nullptr);
            if (before.sa_handler == SIG_DFL) {
                static_cast<void>(::raise(signo));
            } else if (before.sa_handler != SIG_IGN && (before.sa_flags & SA_SIGINFO) != 0) {
                before.sa_sigaction(signo, info, context);
            } else if (before.sa_handler != SIG_IGN) {
                before.sa_handler(signo);
            }
        };
        sigemptyset(&act.sa_mask);
        sigaction(sig, &act, &previous.at(static_cast<size_t>(sig)));
    }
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
