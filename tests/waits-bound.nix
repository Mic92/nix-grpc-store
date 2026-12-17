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
#   given look: 8 s of CPU wait in a gap ends it at that look, and at the
#   next if that look's read fails; 16 gaps of 0.5 s, 0.45 s of each
#   waiting for a CPU (starved, not stopped), end it at look 14, where
#   looks counted at 0.1 s each would stay under 6 s; failed reads, CPU
#   wait in sleeps cut short, and reads low or high with no stop beside
#   them change nothing; CPU wait between the clock's own reads counts as
#   a stop of that length would; the clock never
#   ends before the script ran the bound, less 0.1 s a gap with a stop,
#   in a cascade of shrinking waits after a stop and 4000 random scripts
#   (wrong reads in half of them); and the real kernel's CPU wait reads
#   as a number.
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
      import random

      class Script:
          # t: the time; d: the CPU wait so far; look: the gaps so far;
          # stopped, stops: s stopped so far, and in how many gaps.
          # gap[k]: s of CPU wait in gap k; sleep[k]: s the clock sleeps
          # in gap k (the tick if not given); stop[k]: s stopped in gap
          # k; split[k]: s of CPU wait right after the clock reads the
          # time at look k (0: the start); fail: looks whose reads of
          # the CPU wait fail; low[k]: s by which look k's reads of it
          # are short (less than 0: high).
          def __init__(self, gap=None, sleep=None, stop=None, split=None, fail=(), low=None):
              self.t, self.d, self.look, self.stopped, self.stops = 0.0, 0.0, 0, 0.0, 0
              self.gap, self.sleep, self.stop = gap or {}, sleep or {}, stop or {}
              self.split, self.fail, self.low = dict(split or {}), fail, low or {}

          def wait(self, timeout):
              self.look += 1
              s, stop = self.gap.get(self.look, 0.0), self.stop.get(self.look, 0.0)
              self.t += self.sleep.get(self.look, timeout) + s + stop
              self.d, self.stopped, self.stops = self.d + s, self.stopped + stop, self.stops + (stop > 0)
              return self.look > 1000

      class Clock(RunningBound):
          def __init__(self, script, bound=6):
              super().__init__(bound)
              self.script = script
              self.finished = script
              self.fired = None

          def now(self):
              s = self.script
              t, w = s.t, s.split.pop(s.look, 0.0)
              s.t, s.d = s.t + w, s.d + w
              return t

          def waited(self):
              s = self.script
              return None if s.look in s.fail else s.d - s.low.get(s.look, 0.0)

          def report(self):
              s = self.script
              self.fired, self.real, self.stops = s.look, s.t - s.stopped, s.stops

          def end(self):
              pass

      def run(bound=6, **script):
          clock = Clock(Script(**script), bound)
          clock.run()
          return clock

      def fires(**script):
          return run(**script).fired

      for name, script, look in [
          ("0.45 s in each of 16 gaps of 0.5 s", {"gap": {k: 0.45 for k in range(1, 17)}}, 14),
          ("8 s in a gap", {"gap": {1: 8.0}}, 1),
          ("8 s in a gap whose read fails", {"gap": {1: 8.0}, "fail": {1}}, 2),
      ]:
          fired = fires(**script)
          assert fired == look, f"CPU wait of {name}: the clock ended at look {fired}, not {look}"
      # Each script must end the clock where its second does. 0.013 s and
      # 0.023 s keep counts off a multiple of the tick.
      a = {"gap": {1: 0.013} | {k: 0.05 for k in range(2, 42)}, "stop": {43: 5.2}}
      short = {"stop": {38: 10.0}, "sleep": {k: 0.023 for k in range(1, 38)}}
      wrong = []
      for name, script, same in [
          ("a failed read", {"gap": {1: 4.0}, "fail": {2}}, {"gap": {1: 4.0}}),
          # the stop counts 0.1 s, not again the wait of those gaps
          ("CPU wait in gaps whose reads fail, then a stop", a | {"fail": set(range(2, 42))}, a),
          ("CPU wait in sleeps cut short, then a stop", short | {"gap": {k: 0.01 for k in range(1, 38)}, "sleep": {k: 0.013 for k in range(1, 38)}}, short),
          # the clock is between its own reads: counted as a stop is
          ("8 s between the clock's start reads", {"split": {0: 8.0}, "sleep": {5: 0.063}}, {"stop": {1: 8.0}, "sleep": {5: 0.063}}),
          ("8 s between the reads of a look after a stop", {"stop": {2: 50.0}, "split": {2: 8.0}, "sleep": {5: 0.063}}, {"stop": {2: 50.0, 3: 8.0}, "sleep": {5: 0.063}}),
          # wrong reads, with no stop beside them
          ("a read 100 s low", {"low": {2: 100.0}}, {}),
          ("a start read 100 s low, then a failed read", {"low": {0: 100.0}, "fail": {1}}, {"fail": {1}}),
          ("a start read 100 s low, then a stop", {"low": {0: 100.0}, "stop": {3: 50.0}}, {"stop": {3: 50.0}}),
          ("a read 100 s high, then a stop", {"low": {2: -100.0}, "stop": {4: 50.0}}, {"stop": {4: 50.0}}),
          # the last gap's wait counts once, in its gap or the span's
          ("a failed read, then 5.93 s in a gap with no sleep", {"sleep": {1: 0.0, 2: 0.0}, "gap": {2: 5.93}, "fail": {1}}, {"sleep": {1: 0.0, 2: 0.0}, "gap": {2: 5.93}}),
      ]:
          fired, look = fires(**script), fires(**same)
          if fired != look:
              wrong.append(f"{name}: the clock ended at look {fired}, not {look}")
      assert not wrong, "; ".join(wrong)
      # Never early: where the clock ends, the script ran (not stopped)
      # at least the bound, less 0.1 s for each gap with a stop; with
      # wrong reads (and no stop), at least the bound. A stop, then CPU
      # wait between each look's reads that shrinks, look by look (a
      # bound of 300 s); then random scripts.
      early = []
      cascade = {"stop": {1: 50.0}, "split": {k: 6.0 - 0.06 * (k - 1) for k in range(1, 101)}}
      scripts = [(300, cascade)]
      rng = random.Random(1216)
      for i in range(4000):
          n = rng.randint(1, 200)
          script = {
              "gap": {k: rng.choice([0, 0, 0, 0.01, 0.3, 2.0]) for k in range(1, n)},
              "sleep": {k: rng.choice([0.05, 0.05, 0.0, 0.01]) for k in range(1, n)},
              "split": {k: rng.choice([0, 0, 0, 0.02, 1.0]) for k in range(1, n)},
              "fail": {k for k in range(1, n) if rng.random() < 0.3},
          }
          if i % 2:
              script["low"] = {k: rng.choice([0, 0, 0, 100.0, -100.0, 1.0]) for k in range(n)}
          else:
              script["stop"] = {k: rng.choice([0, 0, 0, 0, 0.07, 3.0, 50.0]) for k in range(1, n)}
          scripts.append((6, script))
      for i, (bound, script) in enumerate(scripts):
          clock = run(bound, **script)
          if clock.fired is not None and clock.real + clock.stops * RunningBound.most < bound - 1e-9:
              early.append(f"script {i} ended at look {clock.fired} after {clock.real:.3f} s running, {clock.stops} gaps stopped")
      assert not early, f"{len(early)} scripts ended the clock early: " + "; ".join(early[:3])
      # The cases above stand in for the kernel; this kernel must report
      # the CPU wait itself, or the clock counts a starved gap as 0.1 s.
      w = RunningBound.waited()
      assert isinstance(w, float), f"RunningBound.waited() read no CPU wait from this kernel: {w!r}"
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
    echo $stopped $flap $scripted > $out
  ''
