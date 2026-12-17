# The global bound of tests/lib/waits.nix, on the driver alone (no
# machines), each with a 20 s globalTimeout:
# - hang: waits for an event that never comes; fails at its bound, saying
#   where it waited, and ends by terminate_test;
# - hang-report: the same with a report that raises; still ends by
#   terminate_test;
# - hang-release: the same with a terminate_test that raises; still ends
#   by SIGTERM (exit 143);
# - stopped: stopped (SIGSTOP, as a cgroup freezer stops every thread)
#   for 60 s, three times its bound, running for little of it; passes;
# - flap: stopped 1.8 s and continued 0.2 s for 60 s, about 6 s running;
#   passes;
# - starved: a clock of 6 s on one CPU at SCHED_IDLE while 128 busy
#   processes hold that CPU for 8 s, runnable but not running (not
#   stopped); its looks counted at 0.1 s each would stay under 6 s, and
#   it must still reach its bound;
# - scripted: the clock's reads of the time and of its CPU wait come from
#   a script, with no real time passing, and a clock of 6 s must end at a
#   given look: 8 s of CPU wait in a gap ends it at that look, as does 8 s
#   right after the clock reads its start; 8 s that falls between a look's
#   two reads, at the next; a read of the CPU wait that fails changes
#   nothing.
# A hang test that its bound does not end is ended by SIGALRM after 300 s
# of wall time, without terminate_test's line, and the check fails.
{ pkgs }:
let
  test =
    name: script:
    pkgs.testers.runNixOSTest {
      inherit name;
      globalTimeout = 20;
      nodes = { };
      testScript = ''
        ${import ./lib/waits.nix}
        ${script}
      '';
    };

  hang =
    name: script:
    pkgs.testers.testBuildFailure
      (test name ''
        signal.alarm(300)
        ${script}
        wait_until("an event that never comes", lambda: False)
      '').config.rawTestDerivation;

  stopper = pattern: ''
    import os, subprocess
    me = os.getpid()
    subprocess.run([sys.executable, "-c", f"import os, signal, time\n${pattern}"], check=True)
  '';
in
pkgs.runCommand "waits-bound"
  {
    hang = hang "waits-bound-hang" "";
    # The report reads the script's lines from driver.tests.
    hangReport = hang "waits-bound-hang-report" ''driver.tests = ""'';
    hangRelease = hang "waits-bound-hang-release" ''
      def release_fails():
          raise RuntimeError("a machine's release failed")

      setattr(driver, "terminate_test", release_fails)
    '';
    stopped = test "waits-bound-stopped" (
      stopper "os.kill({me}, signal.SIGSTOP); time.sleep(60); os.kill({me}, signal.SIGCONT)"
    );
    flap = test "waits-bound-flap" (
      stopper ''end = time.monotonic() + 60\nwhile time.monotonic() < end:\n    os.kill({me}, signal.SIGSTOP); time.sleep(1.8)\n    os.kill({me}, signal.SIGCONT); time.sleep(0.2)''
    );
    starved = test "waits-bound-starved" ''
      import os, subprocess
      cpu = min(os.sched_getaffinity(0))

      def delay():
          # this thread's time runnable but not running
          with open("/proc/thread-self/schedstat") as f:
              return int(f.read().split()[1]) / 1e9

      class Looks(threading.Event):
          def __init__(self, at):
              super().__init__()
              self.at = at

          def wait(self, timeout=None):
              done = super().wait(timeout)
              self.at.append((time.monotonic(), delay()))
              return done

      class Clock(RunningBound):
          def __init__(self, bound):
              super().__init__(bound)
              self.at: list[tuple[float, float]] = []
              self.fired: float | None = None
              self.finished = Looks(self.at)

          def run(self):
              os.sched_setaffinity(0, {cpu})
              os.sched_setscheduler(0, os.SCHED_IDLE, os.sched_param(0))
              self.at.append((time.monotonic(), delay()))
              super().run()

          def report(self):
              self.fired = self.at[-1][0]

          def end(self):
              pass

      clock = Clock(6)
      clock.start()
      # Its first look: it has its start, and the CPU is starved only after.
      for _ in range(100):
          if len(clock.at) > 1:
              break
          time.sleep(0.05)
      spin = "import os, sys, time\nfor _ in range(127):\n    if os.fork() == 0:\n        break\nos.sched_setaffinity(0, {int(sys.argv[1])})\nend = time.monotonic() + 60\nwhile time.monotonic() < end:\n    pass"
      hogs = subprocess.Popen([sys.executable, "-c", spin, str(cpu)], start_new_session=True)
      time.sleep(8)
      os.killpg(hogs.pid, signal.SIGKILL)
      hogs.wait()
      killed = time.monotonic()
      for _ in range(100):
          if clock.fired is not None or clock.at[-1][0] > killed:
              break
          time.sleep(0.05)
      clock.cancel()
      clock.join(10)
      at = clock.at
      at = at[: next((i for i, (t, _) in enumerate(at) if t > killed), len(at) - 1) + 1]
      wall, starved = at[-1][0] - at[0][0], at[-1][1] - at[0][1]
      capped = sum(min(b[0] - a[0], RunningBound.most) for a, b in zip(at, at[1:]))
      log.info(f"{len(at) - 1} looks in {wall:.2f} s, {starved:.2f} s of it waiting for a CPU; at most {RunningBound.most} s a look: {capped:.2f} s")
      assert starved > wall / 2, f"the clock was not starved: {starved:.2f} s of {wall:.2f} s"
      assert capped < clock.interval, f"the clock was starved too little: {capped:.2f} s at most {RunningBound.most} s a look"
      assert clock.fired is not None, f"the clock counted under {clock.interval:.0f} s in {wall:.2f} s, {starved:.2f} s of it starved"
    '';
    # scripted: no real time passes, so a freeze of the builder cannot
    # move which look ends the clock. Lost, an 8 s CPU wait leaves a 6 s
    # clock about 116 looks short.
    scripted = test "waits-bound-scripted" ''
      class Script:
          # t: the time; d: the CPU wait so far; look: the gaps so far.
          # gap[k]: s of CPU wait in gap k; split[k]: s of CPU wait right
          # after the clock reads the time at look k; fail: looks whose
          # read of the CPU wait fails.
          def __init__(self, gap=None, split=None, fail=()):
              self.t, self.d, self.look = 0.0, 0.0, 0
              self.gap, self.split, self.fail = gap or {}, split or {}, fail

          def wait(self, timeout):
              self.look += 1
              s = self.gap.get(self.look, 0.0)
              self.t, self.d = self.t + timeout + s, self.d + s
              return self.look > 1000

      class Clock(RunningBound):
          def __init__(self, script):
              super().__init__(6)
              self.script = script
              self.finished = script
              self.fired = None

          def now(self):
              s = self.script
              t, w = s.t, s.split.get(s.look, 0.0)
              s.t, s.d = s.t + w, s.d + w
              return t

          def waited(self):
              return None if self.script.look in self.script.fail else self.script.d

          def report(self):
              self.fired = self.script.look

          def end(self):
              pass

      def fires(**script):
          clock = Clock(Script(**script))
          clock.run()
          return clock.fired

      for name, script, look in [
          ("in a gap", {"gap": {1: 8.0}}, 1),
          ("right after the clock reads its start", {"split": {0: 8.0}}, 1),
          ("between a look's two reads", {"split": {2: 8.0}}, 3),
      ]:
          fired = fires(**script)
          assert fired == look, f"8 s of CPU wait {name}: the clock ended at look {fired}, not {look}"
      # 4 s of CPU wait counted at look 1, then a read at look 2 that
      # fails: it must change nothing.
      fired, look = fires(gap={1: 4.0}, fail={2}), fires(gap={1: 4.0})
      assert fired == look, f"a failed read of the CPU wait: the clock ended at look {fired}, not {look}"
    '';
  }
  ''
    set -x # each check names itself, so a miss says what it missed
    grep -F "the test ran 20 s, its globalTimeout (a freeze counts at most 0.1 s), and did not finish" $hang/testBuildFailure.log
    grep -F 'wait_until("an event that never comes", lambda: False)' $hang/testBuildFailure.log
    grep -F "timeout reached; test terminating" $hang/testBuildFailure.log
    grep -F "timeout reached; test terminating" $hangReport/testBuildFailure.log
    grep -F "the test ran 20 s" $hangRelease/testBuildFailure.log
    [ "$(cat $hangRelease/testBuildFailure.exit)" = 143 ]
    echo $stopped $flap $starved $scripted > $out
  ''
