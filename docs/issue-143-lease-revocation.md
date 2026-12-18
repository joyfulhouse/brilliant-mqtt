# Issue #143: lease revocation and remaining ambiguity

Issue #143 is the recovered-but-unrecorded writer-death residual. A bridge
recovers its local bus, cannot record that success in the phase marker, and
then dies. Its stale failed-attempt record then looks like native-crash
evidence (#133). The writer now revokes that record through its lease
descriptor or, when both descriptor writes fail, on an independent tmpfs.
The watchdog rejects dead-writer evidence on read-only marker storage, and
from any writer that started its own failure chain: one death is not the
crash loop #133 must recover.
These protections cover #143 except in the cases listed under
"Completion limits". No production fault injection, bus commands, reboot, or
deployment was used to validate this change.

## Where the marker lives

The marker defaults to `/run/brilliant-mqtt/bus-phase` on tmpfs, and no shipped
unit makes `/run` read-only. The read-only gate below therefore matters only
when `BUS_PHASE_FILE` points at persistent storage or `/run` itself is
read-only. A second filename on the same filesystem is not independent.
The optional veto uses `/dev/shm` only after checking it is a **different**
tmpfs from the one holding the open marker.

## Independent evidence

A failed marker write is not evidence that the bus recovered. The bridge
retains an existing exclusive marker lease when an unsuccessful local-bus
attempt cannot update its marker. A successful bus read or a transition to
`pre_bus` still releases that lease if replacement, in-place rewrite, and
invalidation cannot record the transition. Before releasing it, the writer
revokes the stale record through the lease descriptor (see below). A
successful read also releases and revokes a retained failed-attempt lease when
marker retries are rate limited. Attribution remains best effort and never
prevents the bridge from operating.

The watchdog keeps one in-memory observer for its phase path. It revokes stale
attribution after these ordered observations:

1. A valid bus record has a contended lease and its exact boot, PID, and
   process start tick are confirmed live.
2. The same record on the same device/inode later has no exclusive lease.
3. After reading that unleased inode, the same process generation is confirmed
   live again. Death between the lock sample and the process sample cannot
   prove an intentional live release. The Linux `PF_EXITING` flag and
   zombie/dead kernel states are excluded from live generation evidence: their
   locks can already be released while `/proc` still exposes the old start
   tick.

The reader holds its shared lock through an unleased record read. A copied
record on a replacement inode does not prove release of the original inode's
lease. The observer's sampled revocation survives a later disappearance of the
same writer generation. Missing or malformed intermediate samples do not erase
it. A changed valid record with a lease and the same generation observed live
can rearm that generation; this is explicit fresh marker evidence, rather than
an inference from a failed write. A changed record first seen after death does
not rearm a revoked generation.

Sampling runs even if systemd start-time metadata is unavailable. The existing
start-time requirement still prevents reboot decisions in that situation.
Gateway, service activity, stale-heartbeat, failure-age, retention, and reboot
journal/admission gates remain in force.

## Read-only marker storage gate

A writer on read-only marker storage cannot record a recovered bus, so a dead
writer's stale attempt there is not crash-loop evidence. The reader samples
`os.fstatvfs` for `ST_RDONLY` through the same open descriptor used for the
record, inode identity, and lease. It retains a successful shared lock through
this sample. A pathname replacement or symlink swap before the later PID check
cannot substitute another mount's flags. Read-only storage, or an `fstatvfs`
failure (writability unknown), rejects dead-writer evidence. Unknown is
deliberately treated as read-only, which fails safe toward no reboot.

On every valid bus sample with read-only or unknown storage, the observer
remembers its writer generation and monotonic sample time in a separate storage
slot, including while that writer is live and leased. This blocks later
dead-writer attribution if recovery cannot rewrite, unlink, or truncate the
marker and the writer dies between polls. Live leased evidence remains eligible
both during the unsafe sample and on later live samples.

A writable remount alone does not rearm dead-writer attribution. Missing or
malformed samples, copies on replacement inodes, and changed records first
seen after that generation's death do not erase this disqualification. To
rearm, the same generation must be confirmed live and leased on writable
storage with `bus_updated_at` strictly after the last unsafe sample. Both
clocks use the same boot's monotonic seconds. The observer retains the newest
such update time as a lower bound for later dead evidence. A different
record is not necessarily newer: an older marker copy can temporarily hide
the original leased inode, or reappear after genuine rearming. A fresh writer
generation's writable-storage crash evidence still qualifies under the
existing gates. State remains bounded to one storage fence, one revoked
generation, and one leased sample per observer, and lasts only for that
watchdog lifetime.

The storage gate only adds rejections to dead-writer evidence. A live writer
that still holds its lease is still accepted on read-only or unknown storage:
its lease is independent evidence that the attempt is current.

## Revocation through the lease descriptor

A writer leaving bus attribution (a successful read, or a `pre_bus` broker-only
retry) truncates its marker only once path-based writes (atomic replacement,
in-place rewrite, and unlink) have failed. Normally it tries all of them in
that call. Within the retry interval after a failed write, a rate-limited
recovery does not retry them. Either way it calls `ftruncate(fd, 0)` on the
leased descriptor while still holding the exclusive `flock`. If truncation
fails, the writer tries `pwrite(fd, b"!", 0)` before releasing the lease.
An existing byte can sometimes be overwritten even when resizing fails.
Changing the first byte invalidates the version token for both the watchdog
and a successor bridge inheriting failure history. Either successful operation
rejects the stale attempt after writer death and across watchdog restarts,
even when the watchdog missed the release.

Revocation runs on these paths:

- The rate-limited recovery return. A successful read within the retry interval
  of a failed write truncates without attempting a write in that call.
- The write-failure path after the atomic replacement and in-place rewrite
  fail and the unlink also fails.
- The outer `OSError`/`UnicodeError` path for an unexpected error mid-update,
  again only if the unlink fails.
- The `BlockingIOError` path. This one is defensive and effectively
  unreachable, since every `BlockingIOError` source inside the update is
  already handled further in.

A failed bus attempt never truncates, so genuine #133 crash-loop evidence is
unchanged whenever marker writes succeed. When they fail, it is retained until
this process leaves bus attribution. With fully broken storage, a later
`pre_bus` in the same process truncates its own earlier failed-attempt record.
That is the safe direction: the process is alive and has moved on, so the
record no longer describes a crash.
If both operations fail, including a zero-byte overwrite, the writer tries
the independent veto below, logs the result and releases the lease.

The lease stream is opened unbuffered and binary (`io.FileIO`). With no
userspace buffer, no stale bytes can be flushed into the inode after a truncate
or by a later close. A buffered stream was shown to rewrite the stale attempt.
Rewrites encode the record before any I/O, so an unencodable record changes
nothing. They loop on short writes and truncate at the current position. A
short write followed by an error can leave a retained failed-attempt marker
with a mixed new-prefix/old-tail record. Such a record almost never parses,
and the leave-attribution paths truncate it afterwards.

On a full tmpfs, an in-place rewrite and an unlink usually still succeed, so
revocation is rarely needed there. The cases that actually reach truncation
are an LSM denial, an I/O error with a persistent `BUS_PHASE_FILE`, the
rate-limited recovery, and an unexpected error mid-update. An immutable or
append-only inode refuses the truncate; that example applies only to
persistent storage, since tmpfs supports the immutable flag only from Linux
6.0.

## Independent veto after descriptor failure

Before releasing the lease, the writer rereads the **leased descriptor**,
not the pathname. Only a canonical v2 bus attempt for this boot, PID and
process start tick qualifies. A successful read or `pre_bus` can publish a
veto, never a continued failed attempt. The veto is a SHA-256 digest of the
configured phase path, a NUL separator and the canonical attempt including
both monotonic times. Replacing the inode with a copy does not evade it.
A later attempt, different writer generation, different path or different
boot does not match. A veto can only subtract evidence: a live lease still
counts and the watchdog consults the veto only after all other dead-writer
checks. A successor bridge also filters vetoed history before inheritance.

Both services must see the same `/dev/shm`. The root writer verifies the
open directory's device number against `/proc/self/mountinfo` (bounded to
256 KiB), requires tmpfs distinct from the leased device, and checks the
mount is writable. A bind alias on the same device is insufficient. The
reader can honor an already committed veto on read-only tmpfs. Each directory
is opened without following links and checked through its descriptor:
root-owned `/dev` not writable by group or others, root-owned sticky `1777`
`shm`, and root-owned `0700` `brilliant-mqtt-bus-veto` on that device.
Untrusted existing paths are not repaired. No SysV IPC, extra service,
mount changes, polling loop or dependency is required.

The writer takes a nonblocking directory lock and atomically replaces the
root-only regular `revoked-v1` file with at most 16 distinct 32-byte digests.
It leaves at most one fixed scratch name after interruption, removed on the
next write. Only the committed name is read. The watchdog also remembers
up to 16 observed matches if the store later disappears. No flash writes or
cleanup timer are involved. The phase record stays v2: old readers ignore
this extra evidence, old writers do not publish it. Update both components
to benefit, following the usual paired update and rollback procedure.

## Crash-loop origin gate

Issue #133 is about a crash loop. A replacement bridge returns to `pre_bus`,
briefly reaches `bus`, and dies again. The bridge carries a failure chain
into a new process only by inheriting it from an earlier generation of the
same boot. That generation must have died with an attempt record that was
recent and not vetoed. The chain keeps its original `failure_started_at`.
Every record also carries its writer's `/proc` start tick
(`process_generation`). Linux counts that tick on the boot-based clock, which
never runs behind the CLOCK_MONOTONIC clock that stamps `failure_started_at`.
They differ only by time spent suspended. So `(tick + 1) / SC_CLK_TCK` bounds
the writer's start from above, and a chain stamped before that bound must
have been inherited.

A dead writer whose chain began after it started is therefore rejected as
dead-writer evidence. It stamped the chain itself and died once. That is
exactly the shape of a recovered-but-unrecorded generation (#143), and it is
not a loop. If the failure continues, the successor inherits the chain and
supplies live or dead evidence of its own. The gate needs no watchdog state.
It applies identically after a watchdog restart, a sampling gap or a
replaced inode, and the phase record format is unchanged.

The gate only adds a rejection on the dead-writer path. Live leased evidence
is unaffected, so the originator of a chain that is still failing counts as
before. A genuine loop's first qualifying dead-writer sample moves from the
originator's death to the first successor's, about one restart cycle later.
This matters only if the chain crossed the threshold during that gap. If the
originator failed for the full threshold while alive and leased, the live
path qualified first. Suspend can only make an originator look inherited,
which is the earlier permissive answer. An unknown tick rate
(`os.sysconf` failure) also keeps the earlier decision. Neither direction can
suppress crash-loop recovery.

### Live clock check (read-only)

The gate's clock assumption still needs confirming on a panel's own kernel.
[`tools/check_proc_start_clock.py`](../tools/check_proc_start_clock.py) is a
standalone, stdlib-only Python 3.10 checker. Run it from a repository
checkout with the source on stdin. Nothing is installed or written on the
panel:

```sh
ssh root@<panel> '/data/switch-embedded/env/bin/python3 -ISB -' \
  < tools/check_proc_start_clock.py > start-clock.json
```

It forks `--samples` idle children of itself (default 20, at most 200). Each
child blocks on a pipe and exits without running anything, and the checker
reaps it. CLOCK_MONOTONIC is read just before and just after each fork, and
the child's `/proc/<pid>/stat` start tick is read while the child is alive.
It then reads the start tick of every process in `/proc`. The report is JSON
with counts, clock margins in seconds, `boottime_minus_monotonic_s` (suspend
time, normally `0.0`), a `verdict` and `reasons`. It contains no PIDs,
process names, hostnames or boot IDs.

| Reason | Meaning |
| --- | --- |
| `start_tick_after_monotonic` | `tick / SC_CLK_TCK` exceeded CLOCK_MONOTONIC read after the fork. The boot-based clock runs ahead, for example after suspend, and the gate is more permissive than designed. |
| `start_bound_before_monotonic` | `(tick + 1) / SC_CLK_TCK` fell below CLOCK_MONOTONIC read before the fork. This breaks the gate's safety assumption: a real crash loop could be rejected. |
| `process_start_after_now` | A process's start tick lies after the current CLOCK_MONOTONIC. |
| `clock_tick_rate_unavailable`, `no_probe_samples` | Inconclusive: the tick rate or every probe failed. |
| `probe_errors`, `scan_truncated` | Inconclusive: some probes failed, or more than 8192 processes were present and the rest were not scanned (`scan.skipped`). A violation in the samples taken still fails. |

The safety check compares against the reading taken before the fork, so a
`pass` cannot exclude a violation smaller than `probe.max_fork_window_s`.
Exit status 0 means `pass`, 1 `fail`, 2 `inconclusive` or invalid
arguments. A pass covers that panel, kernel and boot only. Run it on each
firmware generation in the fleet and keep the reports with private evidence.
It does not exercise the watchdog, a crash loop, or read-only storage.

## Completion limits

A stale recovered record can still authorize the one bounded reboot only
when **all** of the following hold:

1. **Marker writes all fail while storage reports writable.** Atomic
   replacement, in-place rewrite, unlink, `ftruncate` and the one-byte
   `pwrite` were all refused. At the dead-writer sample, and at any earlier
   sample of that generation in this watchdog lifetime, `fstatvfs` reported
   the marker's filesystem as writable. A mount that reports `ST_RDONLY` is
   rejected. Plausible causes are an LSM denial, an I/O error or an immutable
   inode with a persistent `BUS_PHASE_FILE`, or a read-only period that no
   sample saw. In that last case the writer must also die before a later beat
   can record success on the writable storage.
2. **No matching veto exists.** The `/dev/shm` store was missing, shared,
   unverified, full or busy, or the components ran in different mount
   namespaces.
3. **The heartbeat write also failed.** A successful read writes the
   heartbeat before it touches the marker. A recovered bridge with a working
   heartbeat file resets heartbeat age, which is a separate reboot gate.
4. **The dead writer inherited its chain.** At least one earlier bridge
   generation of the same boot died during the same failure chain, and the
   final generation then recovered without recording it. A lone failing
   process that recovers, cannot record it and dies is rejected by the origin
   gate above.
5. **Death and sampling fall in a narrow window.** The writer died within
   `DEAD_WRITER_RETENTION_S` (300 s) of its last recorded attempt. The
   watchdog then sampled after the death but before the successor's main
   process started: a newer `ExecMainStartTimestampMonotonic` rejects older
   records. With `RestartSec=5` that gap is a few seconds per death, against
   a 60-second poll.
6. **The remaining reboot gates pass at that sample.** These are failure and
   heartbeat age of at least `BUS_WATCHDOG_STALE_AFTER`, a reachable gateway,
   an active or activating bridge, and the reboot guard's cooldown and cap.
7. **No sampled release was seen.** This watchdog lifetime did not observe
   the same inode leased by that generation and then released while it was
   alive.

Separately, the writer can die after a successful read but before
invalidation or commit. That window covers only the code between the read
and the marker update, and conditions 3 to 6 still apply.

One case does not depend on writer death. A successor on working storage
inherits the stale chain and is sampled live and leased during its bus
handshake, before its first successful read. The watchdog then counts the
inherited age. This needs a stale heartbeat and a sample inside that
handshake. It is the existing bounded inheritance, unchanged here.

Within condition 4 the final observable state can be exactly the same for
(a) a crash-loop generation that natively crashed during a bus attempt and
(b) one that recovered but could not record it before death. Both leave
identical marker bytes, no lease, the same boot ID, an absent writer PID, an
inherited chain and the same service metadata. Rejecting every such state
would remove native-crash-loop recovery (#133) for loops whose generations
die between polls. Closing it needs a separate recovery/revocation channel
with independently guaranteed delivery or retention (for example, a
watchdog-owned channel acknowledged before the writer proceeds), and a policy
for signal loss and watchdog restarts.

## Regression evidence

`tests/test_bus_wd_health.py` includes synchronized child processes using real
Linux `/proc` identity and `flock`. The writer test covers a successful
truncate, a refused truncate with a successful one-byte overwrite, and
refusal of both operations. In the first two cases both the existing observer
and a newly started one reject the recovered writer's marker after exit.
When both fail with the fallback disabled, the recovered variant keeps
identical old marker bytes. An
observer that samples the live release keeps it revoked after process exit.
The failed-attempt variant retains its lease until exit in all three cases.

`tests/test_phase_veto.py` uses isolated directories, substituting the test
UID and mount qualification for the child-process tests. A real writer is
killed after all phase writes fail, without a live watchdog sample. Two
separate reader processes and a successor bridge reject the old attempt for
a successful read, rate-limited recovery and `pre_bus`, but retain genuine
crash history. Separate tests cover device and filesystem checks, untrusted
paths, interrupted publication, contention, replay and bounded storage.

The fallback-disabled unsampled cases kill the child with `SIGKILL` after its failed update
and before the next poll. With both descriptor operations refused, a watchdog
that sees only writable storage makes the same reboot decision for recovery
and continued failure, given the same stale heartbeat, gateway and service
inputs. A fresh observer that first sees the dead record on simulated
read-only storage rejects both histories, even after a writable remount.
Restarting after the remount loses that evidence. Neither history qualifies
after the 300-second retention window measured from the last recorded attempt.

Other watchdog tests cover the descriptor-based read-only
and unknown storage gate, pathname and symlink swaps before PID checks,
read-only/unknown-to-writable remounts with intervening gaps and record copies,
live leased writers on read-only or unknown storage, replacement-inode and
first-unleased samples, fresh leased rearming, fresh writable-storage crashes,
and the unsampled native-crash ambiguity. A synchronized child also recovers
after a live RO/unknown sample while rewrite, unlink, truncate, and overwrite all fail,
then exits before the next poll. The same observer rejects its stale dead
record on writable storage. Controls distinguish unchanged live writable
samples, fresh unsafe live records, changed records first seen dead, and fresh
changed live-leased writable evidence that rearms dead attribution. A killed
writer sampled only on writable storage retains genuine crash evidence.

The rollback cases use the same child process and real lease. After sampling
the leased attempt at 1898 on unsafe storage, observing a copy from 1600
and then returning to the unchanged 1898 lease on writable storage must not
rearm. After a genuine 1899.25 live writable update, restoring the 1898 bytes
after death must not qualify either. Before the time gate, both sequences
returned a failure age of 1801 seconds at 1901, enough to pass the 1800-second
reboot threshold with the other inputs eligible. Neither requires a real
remount or reboot.

The origin gate has its own tests in `tests/test_bus_wd_health.py`. With
real start ticks and real CLOCK_MONOTONIC, a first child process that dies
after its own bus attempt is rejected, both with and without an observer. A
second child that inherits the chain and dies qualifies. A crash loop seen
only in restart gaps qualifies from its first successor, also with a fresh
observer. The in-process #143 shape (leased attempt, unrecordable recovery,
unsampled release, death) is rejected for an originated chain, including after
a watchdog restart. It still qualifies for an inherited one. The real-process
read-only test above runs in both variants. An unknown tick rate keeps the
earlier decision. Older fixtures stamp chains on fake monotonic clocks against
real start ticks, so `tests/conftest.py` pins every writer as an inheriting
successor unless a test opts out with `real_writer_start` or patches the
bound.

`tests/test_heartbeat.py` covers unrecordable recovery and `pre_bus`
transitions (not dead-writer evidence), retained failed-attempt evidence, a
refused truncate, revocation after a partly failed rewrite, the unbuffered
lease stream, unencodable records, the lease being held during the truncate,
swallowed close errors, revocation after an unexpected error, and revoking an
already-closed lease.
