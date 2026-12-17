# Python for a NixOS testScript: waits without a deadline. The driver's own
# waits (wait_for_unit, wait_until_succeeds, wait_for_open_port, retry) and
# its execute all take one, 15 minutes unless given another. An event that
# never comes hangs the wait here, until the test's globalTimeout ends it. A
# client the wait names that ends first fails it, with its journal.
#
# The driver's own timer counts wall time, which a test spends without
# running while its builder is stopped (frozen). Here a clock ticks every
# 0.05 s, and a tick that comes more than 0.1 s after the last counts 0.1 s,
# plus the time the clock waited for a CPU, which a stopped thread does not.
# A stop adds at most 0.2 s to the count: 0.1 s in its gap, and 0.1 s in
# the next when the clock waits for a CPU between the two reads that end
# the stop. Time the test is not stopped but starved of CPU counts in full
# where its wait can be read. While reads of it fail, a gap counts at most
# 0.1 s beyond wait read before, and the next read that works adds the
# wait since the last that did, less what those gaps counted and 0.1 s:
# the bound may come late, never early. At the bound the test fails with
# where its script is.
''
  import shlex
  import signal
  import sys
  import threading
  import time
  import traceback
  from test_driver.errors import RequestedAssertionFailed

  class RunningBound(threading.Timer):
      # Stands in for the driver's race_timer, so the driver cancels it as it
      # would its own once the test script is over (join_all, cleanup).
      # tick: how often the clock looks, so how late past the bound the test
      # ends (0.05 s) and how often it wakes the driver (20 times a second).
      # most: what one gap between looks may add beyond the time the clock
      # waited for a CPU; twice the tick, so a look
      # that is merely late still counts in full while a stop of any length
      # counts 0.1 s in its gap.
      tick = 0.05
      most = 2 * tick

      def __init__(self, bound):
          super().__init__(bound, lambda: None)
          self.ran = 0.0  # the running time counted so far

      @staticmethod
      def now():
          return time.monotonic()

      @staticmethod
      def waited():
          # This thread's time runnable but not running (run_delay); None
          # where it cannot be read.
          try:
              with open("/proc/thread-self/schedstat") as f:
                  return int(f.read().split()[1]) / 1e9
          except (OSError, ValueError, IndexError):
              return None

      def run(self):
          # owed: time waited for a CPU that no gap has covered yet. A wait
          # that falls between reading the clock and reading the wait shows
          # in this look's wait and the next look's gap. At the start the
          # wait is read first: one between the two reads comes before the
          # clock starts, not in its first gap.
          waited, last, owed = self.waited(), self.now(), 0.0
          lost = None
          while self.ran < self.interval:
              if self.finished.wait(self.tick):
                  return
              now, w = self.now(), self.waited()
              # Owed is only a wait read at both ends of a gap. While reads
              # fail, gaps count as a stop would, and lost sums what they
              # counted. The next read that works gives the wait since the
              # last that did only in total: what those gaps and this one
              # counted is taken off it, as is 0.1 s, since a wait between
              # this look's two reads is in the next gap, which may count
              # up to 0.1 s of it again. The rest counts at once; owed, it
              # would count only as later gaps grow long.
              if w is not None and waited is not None and lost is None:
                  owed += w - waited
              step = min(now - last, self.most + owed)
              self.ran += step
              owed -= min(owed, max(0.0, now - last - self.tick))
              last = now
              if w is None:
                  lost = (lost or 0.0) + step
                  continue
              if waited is not None and lost is not None:
                  self.ran += max(0.0, w - waited - lost - step - self.most)
              waited, lost = w, None
          # The finally ends the test however the report goes;
          # log_test_error keeps the report itself free of log.error's
          # sys.exit.
          try:
              self.report()
          finally:
              self.end()

      def report(self):
          main = sys._current_frames().get(threading.main_thread().ident)
          code = driver.tests.splitlines()
          at = [f"  {code[f.lineno - 1].strip()}" for f in traceback.extract_stack(main) if f.filename == "<string>" and f.lineno] if main else []
          log.log_test_error(
              f"the test ran {self.interval:.0f} s, its globalTimeout (a freeze counts at most {2 * self.most} s),"
              + " and did not finish; its script is at:\n" + ("\n".join(at) or "  (no frame of the script)")
          )

      def end(self):
          # terminate_test releases the machines and sends the driver SIGTERM;
          # the SIGTERM goes even if a release fails.
          try:
              driver.terminate_test()
          finally:
              signal.raise_signal(signal.SIGTERM)

  # Only where the driver armed its own (run_tests; not interactively).
  if driver.race_timer.is_alive():
      driver.race_timer.cancel()
      driver.race_timer = RunningBound(driver.config.global_timeout.total_seconds())
      driver.race_timer.start()
      log.info(f"the test's {driver.race_timer.interval:.0f} s global timeout counts time not frozen")

  def ended(m, unit):
      # Inactive or failed: a unit still deactivating, or activating, runs
      # yet, though `systemctl is-active` says it is not active.
      return m.execute(f"systemctl show -P ActiveState {unit}", timeout=None)[1].strip() in ("inactive", "failed")

  def wait_until(what, cond, clients=(), last=None):
      # For states with no event to wait on: cond() polled. clients are
      # (machine, unit) pairs that bring the state about; once one is gone,
      # last() (cond() unless given) has the last look.
      with log.nested(f"waiting for {what}"):
          while not cond():
              for m, unit in clients:
                  if ended(m, unit):
                      # Once journald has taken what the client wrote.
                      m.execute("journalctl --sync", timeout=None)
                      if (last or cond)():
                          return
                      journal = m.execute(f"journalctl -a --no-pager -u {unit}", timeout=None)[1]
                      raise RequestedAssertionFailed(f"{unit} on {m.name} ended while waiting for {what}:\n{journal}")
              time.sleep(1)

  def wait_succeeds(m, cmd, clients=()):
      out = [""]

      def ok():
          status, out[0] = m.execute(cmd, timeout=None)
          return status == 0

      wait_until(f"{cmd} on {m.name}", ok, clients)
      return out[0]

  def listening(*ports):
      # A shell test that something listens on each of ports. Not a connect
      # (nc -z): a connect to a port in the ephemeral range (32768-60999 by
      # default) that nothing listens on can be given that same port as its
      # source and meet itself, a TCP simultaneous open, which finds the port
      # open. Nor does it start a socket-activated service. If ss fails, so
      # does the test, as when nothing listens.
      return " && ".join(f"out=$(ss -Hltn 'sport = :{p}') && [ -n \"$out\" ]" for p in ports)

  def wait_listening(m, *ports):
      wait_succeeds(m, listening(*ports))

  def wait_unit(m, unit):
      # wait_for_unit's: failed, or inactive with no job to start it, ends it.
      def state():
          return m.execute(f"systemctl show -P ActiveState {unit}", timeout=None)[1].strip()

      def active():
          s = state()
          if s == "inactive" and "No jobs" in m.execute("systemctl list-jobs --full 2>&1", timeout=None)[1] and state() == "inactive":
              s = "inactive with no jobs"
          if s in ["failed", "inactive with no jobs"]:
              journal = m.execute(f"journalctl -a --no-pager -u {unit}", timeout=None)[1]
              raise RequestedAssertionFailed(f"unit {unit} on {m.name} is {s}:\n{journal}")
          return s == "active"

      wait_until(f"unit {unit} on {m.name}", active)

  streams = iter(range(1 << 62))

  def wait_stream(m, cmd, *patterns, more_than=0, clients=(), now=None):
      # The (more_than + 1)th line of cmd's output that matches every pattern
      # (awk EREs; colour escapes dropped), read as cmd hands it over: an
      # event. cmd follows a log from its start, as journalctl -f --no-tail,
      # in the background; its end first fails the wait. So does a client
      # (see wait_until) gone with the line not in `now`, the log so far.
      awk = (
          "BEGIN { m = ARGC - 1; for (i = 1; i <= m; i++) p[i] = ARGV[i]; ARGC = 1 }"
          ' { gsub(/\\033\\[[0-9;]*m/, ""); for (i = 1; i <= m; i++) if ($0 !~ p[i]) next; if (++c >= k) exit }'
          " END { exit (c < k) }"
      )
      match = f"awk -v k={more_than + 1} {shlex.quote(awk)} {' '.join(shlex.quote(x) for x in patterns)}"
      done = f"/tmp/wait-stream-{next(streams)}"
      # (the driver's shell has set -eu: every status is caught)
      m.succeed(
          f"{{ r=0; mkfifo {done}.io; {cmd} > {done}.io 2>/dev/null </dev/null & p=$!; {match} < {done}.io || r=$?;"
          + f" kill $p 2>/dev/null || true; echo $r > {done}.new; mv {done}.new {done}; }} >/dev/null 2>&1 &"
      )

      def seen():
          status, out = m.execute(f"cat {done} 2>/dev/null", timeout=None)
          if status == 0 and out.strip() != "0":
              raise RequestedAssertionFailed(f"{cmd} on {m.name} ended before line {more_than + 1} with {patterns}")
          return status == 0

      def seen_now():
          return seen() or m.execute(f"{match} < <({now})", timeout=None)[0] == 0

      wait_until(f"line {more_than + 1} with {patterns} from {cmd} on {m.name}", seen, clients, seen_now if now else None)

  def wait_journal(m, unit, *patterns, more_than=0, clients=()):
      journal = f"journalctl -a -o cat -u {unit}"
      wait_stream(m, f"{journal} -f --no-tail", *patterns, more_than=more_than, clients=clients, now=journal)
''
