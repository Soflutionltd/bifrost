# brokkr check: what makes it fast, and what keeps it fast

How `brokkr check` spends its wall time in this workspace, the shape of the
configuration that keeps it short, and the rules that stop it growing back.
The sweeps themselves, and what each one covers, are listed in `AGENTS.md`;
`brokkr man sweeps` and `brokkr man test-lanes` are the authority on the tool.

## Measurements

Warm runs on one host (`plantasjen`), from `brokkr check-history` and
`brokkr check --timings`, 2026-12-03:

| | before | after |
|---|---|---|
| warm `brokkr check` | 2m09s | 17.2s |
| test phase | 1m58s | 13.7s |
| clippy phase | 2.6s | 2.5s |
| test executions | 22603 | 22603 |
| slowest test | 5.002s | 0.88s |

The warm check is almost entirely the test phase. Compilation only matters
after an edit, and this workspace has no build script, so nothing rebuilds
on a no-edit run.

Re-measure with `brokkr check --timings` on a warm tree and compare against
`brokkr check-history`. `scripts/timing_by_sweep.py` sums a saved `--timings`
output by sweep and lists every test over one second.

## Where the time went

Two causes, both in the test phase.

**Tests waiting out real budgets.** Five tests each ran for exactly 5.002s,
in both the `workspace` and `install-shape` sweeps: half of all test time.
None of them was exercising a timeout. Each one left something alive that a
teardown waits for, and the teardown's budget expired instead:

- three `bifrost-sync` reattach tests kept a `WriterHandle` across `detach`,
  holding the ack writer's request channel open until its `detach_timeout`;
- an IMAP driver test kept the connection handle alive, so the driver never
  exited and `finish_or_abort` hit `LOGOUT_DRAIN_TIMEOUT`;
- an IMAP search test's scripted server never answered LOGOUT, so the
  driver's drain ran to the same timeout.

**Serial execution.** With no test profile, brokkr runs every plain libtest
lane with `--test-threads=1`, so all 22603 executions ran one at a time.

## The configuration

`[test] default_profile = "edit"` names every `[[check]]` entry and sets
`test_threads = 0`, so tests run concurrently inside each test binary.
Binaries within a sweep, and sweeps, still run one after another.

`parallel` lanes, which also run binaries concurrently, were considered and
rejected. A `parallel` lane has no doctest pass of its own. Replacing it with
a `doc_only` entry runs `cargo test --doc`, which overrides a manifest's
`doctest = false` and makes brokkr refuse forwarded target selectors such as
`brokkr check -p bifrost-net -- --test auth_single_flight`. A
`certifies = "complete"` default profile derives exact doctest carriers but
refuses `-p` and forwarded test arguments. Plain lanes keep doctests inline
under `[test] doctests = true`, honouring each manifest, and keep both
commands working. Revisit this if the serial tail across binaries becomes the
cost: the measurement to take is each sweep's wall time against its slowest
binary.

Entries that select different packages with each package's own features fold
into one `feature_unification = "package"` entry (`no-default`,
`sync-pim-off-and-smtp-tokio`): brokkr runs entries strictly one after
another, and package mode already gives each package its own resolution.
Entries over the same package with different features cannot fold. Use
package-qualified feature tokens in a fold, so a token cannot reach a
package that happens to define a feature of the same name.

An optimized test profile was not adopted: after the fixes above, no test
spends long enough in CPU work for it to pay.

## Rules that keep it fast

- **A test never waits out a real timer to pass.** A test that expects a
  teardown or drain to finish on its own bounds it well inside the budget
  and fails on expiry: the sync reattach fixture's `detach_promptly` under a
  one-hour `detach_timeout`, the IMAP tests' join of the driver task under a
  bound shorter than `LOGOUT_DRAIN_TIMEOUT`. A test that is about a deadline
  runs on a paused tokio clock (`start_paused = true`) and asserts the expiry
  outcome. One known test still leans on a real 50ms window:
  `crates/sync/tests/scheduler_admission.rs` waits before asserting a task
  has not started, which also passes if that task simply has not been
  polled yet. Nothing enforces this rule mechanically: a grep can find
  `std::thread::sleep`, but none of the five cases above slept, they waited
  on a production timeout. The enforcement is the slowest-tests list in
  `--timings`; a test near a whole number of seconds is the signature.
- **A test is safe to run beside the others in its binary.** Since
  `test_threads = 0`, a test that mutates process-global state (a registry, a
  shared `Net` resource or meter) uses keys no other test uses. A test that
  needs tasks to meet in a window uses a paused clock, not a real sleep: the
  `bifrost-net` single-flight tests raced on a 50ms real window before they
  moved to one.
- **The default profile lists every sweep.** An entry missing from
  `[test.profiles.edit] sweeps` is silently never run. The `profile-sweeps`
  `[[script_check]]` (`scripts/check_profile_sweeps.py`) fails the check
  unless the list equals the `[[check]]` names in order.
- **Read-only script checks run in the background stage**, so they never sit
  in series ahead of clippy.
- **No build script prints a value that changes per commit or per run.**
  `cargo:rustc-env` reaches every target of its package and recompiles it and
  everything downstream on every check. There are no build scripts today;
  read build identity with `option_env!` at an executable entry point if one
  is ever needed.
