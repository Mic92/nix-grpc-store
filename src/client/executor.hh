#pragma once
// The client's build run as one state machine. No locking or I/O: the
// caller holds its lock around every call and sends what take*() returns.

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "retry-pause.hh"

namespace nixgrpc::exec {

using JobId = uint32_t;
using Clock = std::chrono::steady_clock;

struct Placement
{
    std::string addr;
    uint64_t assignId = 0;
    std::string system; // the worker's native one, empty from older schedulers
};

// Why a worker bounced a job, read off the call's status (build.cc).
struct Bounce
{
    // The worker did not start on it: the next Want names the placement
    // (Want.refused), and the scheduler places the job elsewhere instead of
    // sending it back there.
    bool refused = false;
    // The worker went away under the call, never got it or turned it down:
    // not the job's fault, so the first such bounce per worker is free.
    bool left = false;
    // The build may go on for us where the scheduler sends us next: we
    // follow it still. Otherwise the worker does not build it for us.
    bool held = false;
    // And the worker had sent the build's log: it has the build. Only then
    // is a counted bounce refunded once we are sent back there.
    bool took = false;
};

enum class Outcome : uint8_t {
    built,            // or failed: the build's own result tells
    cached,
    dependencyFailed,
    lost,             // the scheduler is gone for good
    unplaceable,      // no worker could take it within the grace
    gaveUp,           // bounced too often
    cancelled,        // another build failed and keep-going is off
};

namespace state {
struct Blocked
{
    size_t waiting; // inputs not done
};

struct Wantable
{
};

// Bounced more than once: asks again at `until`.
struct Resting
{
    Clock::time_point until;
};

struct Wanted
{
    std::optional<Clock::time_point> unplaceableSince;
    std::string reason;
};

struct Assigned
{
    Placement at;
};

struct Running
{
    Placement at;
    // A later Assigned elsewhere: followed when this worker bounces us.
    std::optional<Placement> redirect;
};

struct Done
{
    Outcome outcome;
    bool succeeded;
    std::string message;
};
} // namespace state

using JobState =
    std::variant<state::Blocked, state::Wantable, state::Resting, state::Wanted, state::Assigned, state::Running, state::Done>;

class Executor
{
public:
    static constexpr unsigned defaultRescheduleRetries = 8;

    struct Config
    {
        size_t threads = 1;
        unsigned rescheduleRetries = defaultRescheduleRetries;
        bool keepGoing = true;
    };

    explicit Executor(Config cfg)
        : cfg(cfg)
    {
    }

    // Inputs must be added first.
    auto add(double prio, const std::vector<JobId> & inputs) -> JobId
    {
        auto const jid = static_cast<JobId>(jobs.size());
        jobs.push_back(
            {.state = state::Blocked{.waiting = 0}, .prio = prio, .dependants = {}, .failedInput = {}, .bounced = 0, .waits = 0, .leftBy = {}, .refused = 0, .followed = false, .refundable = {}});
        remaining++;
        size_t waiting = 0;
        for (auto const input : inputs) {
            if (!std::holds_alternative<state::Done>(jobs.at(input).state)) {
                jobs.at(input).dependants.push_back(jid);
                waiting++;
            } else if (!std::get<state::Done>(jobs.at(input).state).succeeded) {
                jobs.at(jid).failedInput = input;
            }
        }
        std::get<state::Blocked>(jobs.at(jid).state).waiting = waiting;
        if (waiting == 0) {
            release(jid);
        }
        return jid;
    }

        void blockOn(JobId jid, JobId input)
    {
        auto & job = jobs.at(jid);
        if (!std::holds_alternative<state::Running>(job.state)) {
            return;
        }
        // Re-placed while waiting, it could hold the only slot that can build
        // the input. With the input done already it is cancelled as after a
        // bounce.
        unfollow(jid);
        if (const auto * done = std::get_if<state::Done>(&jobs.at(input).state)) {
            if (!done->succeeded) {
                job.failedInput = input;
            }
            to(jid, state::Blocked{.waiting = 0});
            release(jid);
            return;
        }
        jobs.at(input).dependants.push_back(jid);
        to(jid, state::Blocked{.waiting = 1});
    }

    [[nodiscard]] auto at(JobId jid) const -> const JobState &
    {
        return jobs.at(jid).state;
    }

        [[nodiscard]] auto failedInput(JobId jid) const -> std::optional<JobId>
    {
        return jobs.at(jid).failedInput;
    }

    [[nodiscard]] auto remainingJobs() const -> size_t
    {
        return remaining;
    }

    // A reconnect budget restarts when this moved.
    [[nodiscard]] auto progress() const -> uint64_t
    {
        return progressed;
    }

    // ---- scheduler stream

    // Placed jobs are Wanted again too, so the scheduler keeps their builds.
    void connected()
    {
        stream = true;
        for (JobId jid = 0; jid < jobs.size(); jid++) {
            auto & job = jobs.at(jid);
            if (std::holds_alternative<state::Wanted>(job.state)) {
                to(jid, state::Wantable{});
                wantable.push_back(jid);
            } else if (std::holds_alternative<state::Assigned>(job.state)
                       || std::holds_alternative<state::Running>(job.state)) {
                rewant.push_back(jid);
            }
        }
    }

    // The scheduler drops a client's follows when its stream ends.
    void disconnected()
    {
        stream = false;
        for (auto & job : jobs) {
            job.followed = false;
            job.refused = 0; // another scheduler numbers its own
        }
    }

    // Capped at the build threads, so the scheduler holds no slot we can't use.
    auto takeWants() -> std::vector<JobId>
    {
        std::vector<JobId> out;
        if (!stream) {
            return out;
        }
        out = std::exchange(rewant, {});
        for (auto const jid : out) {
            jobs.at(jid).followed = true;
        }
        std::erase_if(wantable, [&](JobId jid) -> bool { return !std::holds_alternative<state::Wantable>(jobs.at(jid).state); });
        auto const room = std::min(wantable.size(), cfg.threads > active ? cfg.threads - active : 0);
        std::ranges::partial_sort(
            wantable, wantable.begin() + static_cast<std::ptrdiff_t>(room),
            [&](JobId lhs, JobId rhs) -> bool { return jobs.at(lhs).prio > jobs.at(rhs).prio; });
        for (size_t idx = 0; idx < room; idx++) {
            to(wantable.at(idx), state::Wanted{});
            jobs.at(wantable.at(idx)).followed = true;
            out.push_back(wantable.at(idx));
        }
        wantable.erase(wantable.begin(), wantable.begin() + static_cast<std::ptrdiff_t>(room));
        return out;
    }

    // A write failed: these go out again after the next connect.
    void unsent(const std::vector<JobId> & ids)
    {
        for (auto const jid : ids) {
            jobs.at(jid).followed = false;
            if (std::holds_alternative<state::Wanted>(jobs.at(jid).state)) {
                to(jid, state::Wantable{});
                wantable.push_back(jid);
            }
        }
    }

    // Not for a job followed again since.
    auto takeCancels() -> std::vector<JobId>
    {
        std::erase_if(cancels, [&](JobId jid) -> bool { return jobs.at(jid).followed; });
        return std::exchange(cancels, {});
    }

    struct Batch
    {
        std::vector<JobId> wants;
        std::vector<JobId> cancels;
    };

    // What to send next: Cancels first and alone, the Wants at the next
    // call. A scheduler that does not keep one client's messages in order
    // applies a message without a Want before it reads the next one, but two
    // messages with Wants in either order. Wants are taken first all the
    // same: a bounced job wanted again at once is not cancelled, so the
    // scheduler keeps its entry and its placement.
    auto takeBatch() -> Batch
    {
        auto more = takeWants();
        taken.insert(taken.end(), more.begin(), more.end());
        if (auto gone = takeCancels(); !gone.empty()) {
            return {.wants = {}, .cancels = std::move(gone)};
        }
        return {.wants = std::exchange(taken, {}), .cancels = {}};
    }

    void onAssigned(JobId jid, Placement placement)
    {
        auto & job = jobs.at(jid);
        if (placement.addr.empty()) {
            return;
        }
        if (auto * run = std::get_if<state::Running>(&job.state)) {
            if (placement.addr != run->at.addr) {
                run->redirect = std::move(placement);
            }
            return;
        }
        if (auto * asg = std::get_if<state::Assigned>(&job.state)) {
            asg->at = std::move(placement);
            return;
        }
        if (std::holds_alternative<state::Wanted>(job.state)) {
            progressed++;
            if (auto const back = std::exchange(job.refundable, std::nullopt);
                back && back->addr == placement.addr && back->assignId == placement.assignId) {
                job.bounced--; // that worker still holds the build, only our stream to it broke
            }
            to(jid, state::Assigned{.at = std::move(placement)});
            ready.push_back(jid);
        }
    }

    void onCached(JobId jid)
    {
        if (std::holds_alternative<state::Wanted>(jobs.at(jid).state)) {
            settle(jid, {.outcome = Outcome::cached, .succeeded = true, .message = {}});
        }
    }

        auto onUnplaceable(JobId jid, std::string reason, Clock::time_point now) -> bool
    {
        auto * wanted = std::get_if<state::Wanted>(&jobs.at(jid).state);
        if (wanted == nullptr) {
            return false;
        }
        wanted->reason = std::move(reason);
        bool const first = !wanted->unplaceableSince;
        if (first) {
            wanted->unplaceableSince = now;
        }
        return first;
    }

    void onPlaceable(JobId jid)
    {
        if (auto * wanted = std::get_if<state::Wanted>(&jobs.at(jid).state)) {
            wanted->unplaceableSince.reset();
        }
    }

    // Fails what stayed unplaceable past `grace` and asks again for what
    // has rested long enough. When to call again.
    auto reap(Clock::time_point now, Clock::duration grace) -> Clock::time_point
    {
        auto wake = now + grace;
        for (JobId jid = 0; jid < jobs.size(); jid++) {
            if (const auto * resting = std::get_if<state::Resting>(&jobs.at(jid).state)) {
                if (resting->until > now) {
                    wake = std::min(wake, resting->until);
                } else {
                    release(jid);
                }
                continue;
            }
            auto * wanted = std::get_if<state::Wanted>(&jobs.at(jid).state);
            if (wanted == nullptr || !wanted->unplaceableSince) {
                continue;
            }
            if (auto const due = *wanted->unplaceableSince + grace; due > now) {
                wake = std::min(wake, due);
            } else {
                settle(jid, {.outcome = Outcome::unplaceable, .succeeded = false, .message = wanted->reason});
            }
        }
        return wake;
    }

    // ---- build threads

        auto next() -> std::optional<std::pair<JobId, Placement>>
    {
        while (!ready.empty()) {
            auto const jid = ready.front();
            ready.pop_front();
            if (auto * asg = std::get_if<state::Assigned>(&jobs.at(jid).state)) {
                auto placement = std::move(asg->at);
                to(jid, state::Running{.at = placement, .redirect = {}});
                return std::pair(jid, std::move(placement));
            }
        }
        return std::nullopt;
    }

    [[nodiscard]] auto hasReady() const -> bool
    {
        return !ready.empty();
    }

    void finished(JobId jid, bool succeeded)
    {
        if (std::holds_alternative<state::Running>(jobs.at(jid).state)) {
            settle(jid, {.outcome = Outcome::built, .succeeded = succeeded, .message = {}});
        }
    }

    // `why.refused`: the worker did not start on it, so going back there is no
    // use. Not the job's fault, a worker that went away or did not take it
    // (`why.left`): the first such bounce per worker does not count against
    // reschedule-retries, nor wait before the job is wanted again.
    void bounced(JobId jid, Clock::time_point now, Bounce why = {})
    {
        auto & job = jobs.at(jid);
        auto * run = std::get_if<state::Running>(&job.state);
        if (run == nullptr) {
            return;
        }
        if (run->redirect) {
            // Not counted, but the worker has had its free bounce.
            if (why.left) {
                job.leftBy.insert(run->at.addr);
            }
            auto placement = std::move(*run->redirect);
            to(jid, state::Assigned{.at = std::move(placement)});
            ready.push_back(jid);
            return;
        }
        // We take no placement until we want the job again (onAssigned): one
        // made meanwhile would hold a slot until it expires unclaimed. Not
        // after a refusal: the scheduler hears that only from a follower. Not
        // for a build that goes on: a Cancel would revoke it.
        if (!why.refused && !why.held) {
            unfollow(jid);
        }
        bool const free = why.left && job.leftBy.insert(run->at.addr).second;
        // Refunded if the scheduler sends us back to that very placement, where
        // the worker has the build, and only if it counted. Without the build
        // another client that follows the drv may keep the placement, and it
        // would be refunded again and again.
        job.refundable.reset();
        if (!free && why.took) {
            job.refundable = run->at;
        }
        if (!free && ++job.bounced > cfg.rescheduleRetries) {
            settle(
                jid,
                {.outcome = Outcome::gaveUp,
                 .succeeded = false,
                 .message = "gave up after " + std::to_string(job.bounced) + " reschedules"});
            return;
        }
        job.refused = why.refused ? run->at.assignId : 0;
        // The scheduler may know no better worker than the one that just failed.
        // Refunded bounces rest too: the worker may be out of reach for a while.
        if (!free && ++job.waits > 1 && !abandoned && !stopping) {
            to(jid, state::Resting{.until = now + retryPause(job.waits - 1)});
            return;
        }
        to(jid, state::Blocked{.waiting = 0});
        release(jid);
    }

    [[nodiscard]] auto refused(JobId jid) const -> uint64_t { return jobs.at(jid).refused; }

    // The user interrupted: every job ends now, so the scheduler hears a
    // Cancel for each one we follow, whatever its state: a running one,
    // whose call is cancelled, and one whose build goes on after a held
    // bounce. The scheduler revokes their builds.
    void interrupted()
    {
        stopping = true;
        for (JobId jid = 0; jid < jobs.size(); jid++) {
            settle(jid, {.outcome = Outcome::cancelled, .succeeded = false, .message = "interrupted"});
        }
    }

    // No scheduler any more. Placed jobs still build; everything else, now
    // or released later, fails as lost.
    void abandon()
    {
        abandoned = true;
        for (JobId jid = 0; jid < jobs.size(); jid++) {
            auto const & cur = jobs.at(jid).state;
            if (std::holds_alternative<state::Wantable>(cur) || std::holds_alternative<state::Wanted>(cur)
                || std::holds_alternative<state::Resting>(cur)) {
                settle(jid, lostDone());
            }
        }
    }

private:
    struct Job
    {
        JobState state;
        double prio;
        std::vector<JobId> dependants;
        std::optional<JobId> failedInput;
        unsigned bounced;
        unsigned waits; // counted bounces, refunded or not: how long the next one rests
        std::set<std::string> leftBy; // workers that went away or did not take it
        uint64_t refused; // assignment to name in the next Want
        // We sent a Want and no Cancel since. While set, the scheduler may
        // keep the job queued or placed for us.
        bool followed;
        // A bounce off this placement, refunded if the scheduler sends us
        // back to it (bounced).
        std::optional<Placement> refundable;
    };

    Config cfg;
    std::vector<Job> jobs;
    std::vector<JobId> wantable;
    std::vector<JobId> rewant;
    std::vector<JobId> cancels;
    std::vector<JobId> taken; // Wants that takeBatch holds for its next call
    std::deque<JobId> ready;
    size_t remaining = 0;
    size_t active = 0; // Wanted, Assigned or Running
    uint64_t progressed = 0;
    bool stream = false;
    bool abandoned = false;
    bool stopping = false;

    static auto lostDone() -> state::Done
    {
        return {.outcome = Outcome::lost, .succeeded = false, .message = "scheduler connection lost"};
    }

    static auto isActive(const JobState & cur) -> bool
    {
        return std::holds_alternative<state::Wanted>(cur) || std::holds_alternative<state::Assigned>(cur)
               || std::holds_alternative<state::Running>(cur);
    }

        void to(JobId jid, JobState next)
    {
        auto & cur = jobs.at(jid).state;
        active -= isActive(cur) ? 1 : 0;
        active += isActive(next) ? 1 : 0;
        cur = std::move(next);
    }

    static auto cancelledDone() -> state::Done
    {
        return {.outcome = Outcome::cancelled, .succeeded = false, .message = "cancelled: another build failed"};
    }

    auto unblock(JobId jid) -> std::optional<state::Done>
    {
        if (jobs.at(jid).failedInput) {
            return state::Done{.outcome = Outcome::dependencyFailed, .succeeded = false, .message = "dependency failed"};
        }
        if (stopping) {
            return cancelledDone();
        }
        if (abandoned) {
            return lostDone();
        }
        to(jid, state::Wantable{});
        wantable.push_back(jid);
        return std::nullopt;
    }

    void release(JobId jid)
    {
        if (auto done = unblock(jid)) {
            settle(jid, std::move(*done));
        }
    }

    using Work = std::vector<std::pair<JobId, state::Done>>;

    // Iterative: a failure can cascade through a deep graph.
    void settle(JobId first, state::Done done)
    {
        Work work;
        work.emplace_back(first, std::move(done));
        while (!work.empty()) {
            auto [jid, result] = std::move(work.back());
            work.pop_back();
            auto & job = jobs.at(jid);
            if (std::holds_alternative<state::Done>(job.state)) {
                continue;
            }
            unfollow(jid);
            bool const failed = !result.succeeded;
            to(jid, std::move(result));
            remaining--;
            progressed++;
            releaseDependants(jid, failed, work);
            if (failed && !cfg.keepGoing && !stopping) {
                stopAll(work);
            }
        }
    }

    // Every job we stop following is cancelled, whatever its state or
    // outcome: the scheduler ignores a Cancel for an entry it already ended,
    // and would otherwise keep placing it for nobody.
    void unfollow(JobId jid)
    {
        if (std::exchange(jobs.at(jid).followed, false)) {
            cancels.push_back(jid);
        }
    }

    void releaseDependants(JobId jid, bool failed, Work & work)
    {
        for (auto const dep : jobs.at(jid).dependants) {
            auto & dnt = jobs.at(dep);
            auto * blk = std::get_if<state::Blocked>(&dnt.state);
            if (blk == nullptr) {
                continue;
            }
            if (failed && !dnt.failedInput) {
                dnt.failedInput = jid;
            }
            if (--blk->waiting == 0) {
                if (auto next = unblock(dep)) {
                    work.emplace_back(dep, std::move(*next));
                }
            }
        }
    }

        void stopAll(Work & work)
    {
        stopping = true;
        for (JobId other = 0; other < jobs.size(); other++) {
            auto const & cur = jobs.at(other).state;
            if (!std::holds_alternative<state::Running>(cur) && !std::holds_alternative<state::Done>(cur)) {
                work.emplace_back(other, cancelledDone());
            }
        }
    }
};

} // namespace nixgrpc::exec
