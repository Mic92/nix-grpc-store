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
# - scripted: the clock's reads of the time and of its CPU wait come from
#   a script, with no real time passing, and a clock of 6 s must end at a
#   given look: 8 s of CPU wait in a gap ends it at that look, as does 8 s
#   right after the clock reads its start; 8 s that falls between a look's
#   two reads, at the next, as does 8 s in a gap whose read fails; a read
#   of the CPU wait that fails changes nothing, nor does CPU wait in gaps
#   whose reads fail when a stop follows; 16 gaps of 0.5 s, 0.45 s of each
#   waiting for a CPU (starved, not stopped), end it at look 12, where
#   looks counted at 0.1 s each would stay under 6 s; and the real
#   kernel's CPU wait reads as a number.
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
    # scripted: no real time passes, so a freeze of the builder cannot
    # move which look ends the clock. Lost, an 8 s CPU wait leaves a 6 s
    # clock about 116 looks short.
    scripted = test "waits-bound-scripted" ''
      class Script:
          # t: the time; d: the CPU wait so far; look: the gaps so far.
          # gap[k]: s of CPU wait in gap k; split[k]: s of CPU wait right
          # after the clock reads the time at look k; fail: looks whose
          # read of the CPU wait fails; stop[k]: s stopped in gap k.
          def __init__(self, gap=None, split=None, fail=(), stop=None):
              self.t, self.d, self.look = 0.0, 0.0, 0
              self.gap, self.split, self.fail, self.stop = gap or {}, split or {}, fail, stop or {}

          def wait(self, timeout):
              self.look += 1
              s = self.gap.get(self.look, 0.0)
              self.t, self.d = self.t + timeout + s + self.stop.get(self.look, 0.0), self.d + s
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
          ("0.45 s in each of 16 gaps of 0.5 s", {"gap": {k: 0.45 for k in range(1, 17)}}, 12),
          ("8 s in a gap", {"gap": {1: 8.0}}, 1),
          ("8 s right after the clock reads its start", {"split": {0: 8.0}}, 1),
          ("8 s between a look's two reads", {"split": {2: 8.0}}, 3),
          ("8 s in a gap whose read fails", {"gap": {1: 8.0}, "fail": {1}}, 2),
      ]:
          fired = fires(**script)
          assert fired == look, f"CPU wait of {name}: the clock ended at look {fired}, not {look}"
      # 4 s of CPU wait counted at look 1, then a read at look 2 that
      # fails: it must change nothing.
      fired, look = fires(gap={1: 4.0}, fail={2}), fires(gap={1: 4.0})
      assert fired == look, f"a failed read of the CPU wait: the clock ended at look {fired}, not {look}"
      # 0.05 s of CPU wait in each of 40 gaps whose reads fail, then a
      # 5.2 s stop: the stop counts 0.1 s, as it does when no read fails,
      # not again the wait of those gaps (counted when they were). The
      # 0.013 s keeps the count off a multiple of the tick.
      script = {"gap": {1: 0.013} | {k: 0.05 for k in range(2, 42)}, "stop": {43: 5.2}}
      fired, look = fires(fail=set(range(2, 42)), **script), fires(**script)
      assert fired == look, f"CPU wait in gaps whose reads fail, then a stop: the clock ended at look {fired}, not {look}"
      # The cases above stand in for the kernel; this kernel must report
      # the CPU wait itself, or the clock counts a starved gap as 0.1 s.
      w = RunningBound.waited()
      assert isinstance(w, float), f"RunningBound.waited() read no CPU wait from this kernel: {w!r}"
    '';
  }
  ''
    set -x # each check names itself, so a miss says what it missed
    grep -F "the test ran 20 s, its globalTimeout (a freeze counts at most 0.2 s), and did not finish" $hang/testBuildFailure.log
    grep -F 'wait_until("an event that never comes", lambda: False)' $hang/testBuildFailure.log
    grep -F "timeout reached; test terminating" $hang/testBuildFailure.log
    grep -F "timeout reached; test terminating" $hangReport/testBuildFailure.log
    grep -F "the test ran 20 s" $hangRelease/testBuildFailure.log
    [ "$(cat $hangRelease/testBuildFailure.exit)" = 143 ]
    echo $stopped $flap $scripted > $out
  ''
