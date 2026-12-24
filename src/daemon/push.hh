#pragma once
// The long-running `niks3 push --stdin` child and acknowledged publishing through it.

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include <curl/curl.h>
#include <nlohmann/json.hpp>
#include <poll.h>
#include <sys/ioctl.h>
#include <unistd.h>

#include <nix/util/error.hh>
#include <nix/util/sync.hh>
#include <nix/util/file-descriptor.hh>
#include <nix/util/serialise.hh>
#include <nix/util/util.hh>
#include <nix/util/processes.hh>

#include "line-reader.hh"
#include "logfmt.hh"

namespace nixgrpc {

// Polled about once a second by blocking waits so a gone client or a
// daemon shutdown does not pin a handler thread forever.
using Cancelled = std::function<bool()>;
constexpr std::chrono::seconds cancelPoll{1};

struct CancelledWait : nix::Error
{
    using nix::Error::Error;
};

inline auto never() -> bool
{
    return false;
}


// One long-lived `niks3 push --stdin`. A request line names paths and blocks
// until every one was acked. If the child dies all waiters fail and the next
// request respawns it.
class PushProcess
{
public:
    using Argv = std::vector<std::string>;

    explicit PushProcess(Argv argv)
        : argv(std::move(argv))
    {
    }

    PushProcess(const PushProcess &) = delete;
    PushProcess(PushProcess &&) = delete;
    auto operator=(const PushProcess &) -> PushProcess & = delete;
    auto operator=(PushProcess &&) -> PushProcess & = delete;

    ~PushProcess()
    {
        // Before stdin closes: the queued logs still go to the child.
        logWriter = {};
        {
            auto lck = state.lock();
            lck->stdinFd.reset(); // EOF: child drains and exits
        }
        if (reader.joinable()) {
            reader.join();
        }
    }

    // What niks3 signed each path with. Paths it already had come without.
    using Signatures = std::map<std::string, std::set<std::string>>;

    // Returns after niks3 committed all of `paths`.
    auto pushWait(const std::vector<std::string> & paths, const Cancelled & cancelled = never) -> Signatures
    {
        auto const pending = std::make_shared<Pending>(paths.size());
        uint64_t reqId = 0;
        std::shared_ptr<nix::AutoCloseFD> stdinFd;
        {
            auto lck = state.lock();
            ensureChild(lck);
            reqId = ++lck->lastId;
            lck->waiting[reqId] = pending;
            stdinFd = lck->stdinFd;
        }
        // Not under the State lock: a full stdin pipe must not keep readAcks
        // from draining the child's stdout.
        nlohmann::json const req{{"id", reqId}, {"paths", paths}};
        try {
            std::scoped_lock const one(writeMutex);
            nix::writeFull(stdinFd->get(), req.dump() + "\n", false);
        } catch (...) {
            state.lock()->waiting.erase(reqId);
            throw;
        }
        auto res = pending->wait(cancelled);
        if (res.status == "cancelled") {
            state.lock()->waiting.erase(reqId);
            throw CancelledWait("niks3 push: %s", res.message);
        }
        if (res.status != "ok") {
            throw nix::Error("niks3 push: %s", res.message);
        }
        return std::move(res.signatures);
    }

    // Uploads the log Nix kept of `drvPath`. Returns at once: a log must not
    // delay the result of its build. The outcome goes to our own log.
    void pushLog(std::string drvPath)
    {
        std::scoped_lock const lock(logsMutex);
        if (logs.size() >= maxQueuedLogs) {
            logLine(LogLevel::info, {{"event", "build_log_dropped"}, {"drv", logs.front()}});
            logs.pop_front();
        }
        logs.push_back(std::move(drvPath));
        if (!logWriter.joinable()) {
            logWriter = std::jthread([this](const std::stop_token & stop) -> void { writeLogs(stop); });
        }
        logQueued.notify_one();
    }

private:
    // ack()/fail() run under the State lock, wait() under its own.
    struct Pending
    {
        void report()
        {
            if (log.empty()) {
                return;
            }
            auto const res = wait(never);
            if (res.status == "ok") {
                logLine(LogLevel::info, {{"event", "build_log_pushed"}, {"drv", log}});
            } else {
                logLine(LogLevel::info, {{"event", "build_log_push_failed"}, {"drv", log}, {"why", res.message}});
            }
        }

        struct Result
        {
            std::string status = "ok";
            std::string message;
            Signatures signatures;
        };

        // `log` names the derivation of a build log, which nobody waits for.
        explicit Pending(size_t count, std::string log = {})
            : log(std::move(log))
            , sync(Inner{.left = count})
        {
        }

        // True once every path of the request was acked.
        struct Ack
        {
            std::string status;
            std::string message;
            std::string path;
            std::set<std::string> signatures;
        };

        auto ack(Ack msg) -> bool
        {
            auto inner = sync.lock();
            if (msg.status != "ok") {
                inner->res.status = std::move(msg.status);
                inner->res.message = std::move(msg.message);
            } else if (!msg.signatures.empty()) {
                inner->res.signatures[msg.path] = std::move(msg.signatures);
            }
            if (inner->left > 0) {
                inner->left--;
            }
            if (inner->left == 0) {
                done.notify_all();
            }
            return inner->left == 0;
        }

        void fail(const std::string & message)
        {
            auto inner = sync.lock();
            inner->res.status = "error";
            inner->res.message = message;
            inner->left = 0;
            done.notify_all();
        }

        auto wait(const Cancelled & cancelled) -> Result
        {
            auto inner = sync.lock();
            while (inner->left > 0) {
                if (cancelled()) {
                    return {.status = "cancelled", .message = "gave up waiting for niks3 push"};
                }
                inner.wait_for(done, cancelPoll);
            }
            return std::move(inner->res);
        }

    private:
        struct Inner
        {
            size_t left;
            Result res;
        };
        std::string log;
        nix::Sync<Inner> sync;
        std::condition_variable done;
    };

    struct State
    {
        nix::Pid pid;
        std::shared_ptr<nix::AutoCloseFD> stdinFd;
        uint64_t lastId = 0;
        std::map<uint64_t, std::shared_ptr<Pending>> waiting;
    };

    Argv argv;
    nix::Sync<State> state;
    std::mutex writeMutex;
    std::thread reader;

    // A child that reads slowly may hold up a write, so build logs go
    // through a thread of their own, and the oldest gives way.
    static constexpr size_t maxQueuedLogs = 64;
    std::mutex logsMutex;
    std::deque<std::string> logs;
    std::condition_variable_any logQueued;
    std::jthread logWriter;

    void writeLogs(const std::stop_token & stop)
    {
        for (;;) {
            std::string drvPath;
            {
                std::unique_lock lock(logsMutex);
                logQueued.wait(lock, stop, [&] -> bool { return !logs.empty(); });
                if (logs.empty()) {
                    return;
                }
                drvPath = std::move(logs.front());
                logs.pop_front();
            }
            // Any failure, not only Nix's: at a limit of threads the child's
            // reader cannot start (std::system_error), and an exception that
            // left this thread would end the process.
            try {
                sendLog(drvPath);
            } catch (std::exception & err) {
                logLine(LogLevel::info, {{"event", "build_log_push_failed"}, {"drv", drvPath}, {"why", err.what()}});
            }
        }
    }

    void sendLog(const std::string & drvPath)
    {
        auto const pending = std::make_shared<Pending>(1, drvPath);
        uint64_t reqId = 0;
        std::shared_ptr<nix::AutoCloseFD> stdinFd;
        {
            auto lck = state.lock();
            ensureChild(lck);
            reqId = ++lck->lastId;
            lck->waiting[reqId] = pending;
            stdinFd = lck->stdinFd;
        }
        nlohmann::json const req{{"id", reqId}, {"log", drvPath}};
        try {
            std::scoped_lock const one(writeMutex);
            nix::writeFull(stdinFd->get(), req.dump() + "\n", false);
        } catch (...) {
            state.lock()->waiting.erase(reqId);
            throw;
        }
    }

    void ensureChild(nix::Sync<State>::WriteLock & lck)
    {
        if (lck->stdinFd) {
            return;
        }
        if (reader.joinable()) {
            reader.join(); // previous child is gone, its reader returned
        }
        nix::Pipe toChild;
        nix::Pipe fromChild;
        nix::Pipe childErr;
        toChild.create();
        fromChild.create();
        childErr.create();
        // dieWithParent (PDEATHSIG) fires when the forking gRPC thread exits.
        lck->pid = nix::startProcess(
            [&] -> void {
                if (dup2(toChild.readSide.get(), STDIN_FILENO) == -1
                    || dup2(fromChild.writeSide.get(), STDOUT_FILENO) == -1
                    || dup2(childErr.writeSide.get(), STDERR_FILENO) == -1) {
                    throw nix::SysError("dup2");
                }
                nix::Strings const args(argv.begin(), argv.end());
                execvp(argv.front().c_str(), nix::stringsToCharPtrs(args).data());
                throw nix::SysError("exec %s", argv.front());
            },
            {.dieWithParent = false});
        // Nothing may fail between the start of the reader and the
        // publication of the child: the next push would join the reader with
        // `state` locked, and a reader takes that lock before it ends. Where
        // the start itself fails (EAGAIN at a limit of threads), the child is
        // reaped, and the next push starts another.
        std::shared_ptr<nix::AutoCloseFD> stdinFd;
        try {
            stdinFd = std::make_shared<nix::AutoCloseFD>(std::move(toChild.writeSide));
            reader = std::thread([this,
                                  acks = std::make_shared<nix::AutoCloseFD>(std::move(fromChild.readSide)),
                                  errs = std::make_shared<nix::AutoCloseFD>(std::move(childErr.readSide))] -> void {
                readAcks(acks->get(), ChildStderr(errs->get()));
            });
        } catch (...) {
            lck->pid.kill();
            throw;
        }
        lck->stdinFd = std::move(stdinFd);
        logLine(LogLevel::info, {{"event", "niks3_push_started"}, {"pid", std::to_string(static_cast<pid_t>(lck->pid))}});
    }

    // An ack holds a path, its signatures and an error message. A longer
    // line fails the child, so it cannot stall the other pushes.
    static constexpr std::size_t maxAckLine = 1U << 20U;

    // The child's stderr is a pipe of its own, copied to ours through
    // logText by the child's reader. Were it ours, a stderr whose reader
    // holds it up would put the child to sleep in its write (niks3 push logs
    // a line for each NAR it uploads before it acks), and no ack would come.
    class ChildStderr
    {
    public:
        explicit ChildStderr(int errFd)
            : errFd(errFd)
        {
        }

        // For poll: -1, which poll passes over, once the pipe ended.
        [[nodiscard]] auto fd() const -> int
        {
            return open ? errFd : -1;
        }

        // Copies what the pipe holds now, so the read does not block. Each
        // line it completes is logged; the rest of a line waits for its end,
        // but at maxAckLine bytes it goes as a line of its own. Where poll
        // said the pipe is readable, nothing held means it ended.
        void copy()
        {
            int held = 0;
            if (::ioctl(errFd, FIONREAD, &held) != 0) { // NOLINT(cppcoreguidelines-pro-type-vararg,misc-include-cleaner)
                throw nix::SysError("reading niks3 push's stderr");
            }
            auto const from = pending.size();
            pending.resize(from + static_cast<std::size_t>(held));
            auto const got = held > 0 ? DescriptorRead{errFd}(std::span<char>(pending).subspan(from)) : std::size_t{0};
            pending.resize(from + got);
            open = got != 0;
            if (auto const end = pending.rfind('\n'); end != std::string::npos) {
                logText(pending.substr(0, end + 1));
                pending.erase(0, end + 1);
            }
            for (; pending.size() >= maxAckLine; pending.erase(0, maxAckLine)) {
                logText(pending.substr(0, maxAckLine) + '\n');
            }
        }

        // Once the child is reaped, what it wrote is in the pipe: that is
        // copied, and no more. A process it left running may hold the pipe
        // and write to it as fast as it is read. A last line without its
        // newline gets one.
        void finish()
        {
            try {
                if (open) {
                    copy();
                }
            } catch (std::exception &) { // NOLINT(bugprone-empty-catch): what the pipe held is lost
            }
            if (!pending.empty()) {
                logText(pending + '\n');
            }
        }

    private:
        int errFd;
        bool open = true;
        std::string pending;
    };

    // What LineReader reads the acks with: the child's stdout, and while it
    // waits for that, the child's stderr is copied.
    struct ChildOutput
    {
        int acksFd;
        ChildStderr * errors;

        auto operator()(std::span<char> into) const -> std::size_t
        {
            for (;;) {
                // NOLINTNEXTLINE(misc-include-cleaner): <poll.h> has them.
                std::array<pollfd, 2> fds{{{.fd = acksFd, .events = POLLIN, .revents = 0}, {.fd = errors->fd(), .events = POLLIN, .revents = 0}}};
                if (::poll(fds.data(), fds.size(), -1) < 0) {
                    if (errno == EINTR) {
                        continue;
                    }
                    throw nix::SysError("polling niks3 push's output");
                }
                if (fds.at(1).revents != 0) {
                    errors->copy();
                }
                if (fds.at(0).revents != 0) {
                    return DescriptorRead{acksFd}(into);
                }
            }
        }
    };

    void readAcks(int acksFd, ChildStderr errors)
    {
        std::string why;
        try {
            LineReader lines(ChildOutput{.acksFd = acksFd, .errors = &errors}, maxAckLine);
            while (auto const line = lines.next()) {
                auto const ack = nlohmann::json::parse(*line, nullptr, /*allow_exceptions=*/false);
                if (!ack.is_object()) {
                    continue;
                }
                auto lck = state.lock();
                auto const found = lck->waiting.find(ack.value("id", uint64_t{0}));
                if (found == lck->waiting.end()) {
                    continue;
                }
                if (found->second->ack(
                        {.status = ack.value("status", "error"),
                         .message = ack.value("message", ""),
                         .path = ack.value("path", ""),
                         .signatures = ack.value("signatures", std::set<std::string>{})})) {
                    found->second->report();
                    lck->waiting.erase(found);
                }
            }
            why = "niks3 push exited";
        } catch (std::exception & err) {
            why = err.what();
        }
        auto lck = state.lock();
        lck->stdinFd.reset();
        int const status = lck->pid.kill();
        errors.finish();
        logLine(LogLevel::info, {{"event", "niks3_push_exited"}, {"status", nix::statusToString(status)}, {"why", why}});
        for (auto & [reqId, pending] : lck->waiting) {
            pending->fail(why);
            pending->report();
        }
        lck->waiting.clear();
    }
};

} // namespace nixgrpc
