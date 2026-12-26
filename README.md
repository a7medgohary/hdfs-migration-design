# HDFS migration inside a fixed daily window: design notes

This repository documents the design of a script I wrote to move a large HDFS dataset between two clusters with `distcp`, inside a fixed daily window, without ever leaving the window open.

**This is a design description, not the implementation.** The script itself is not public: it was written for a specific cluster and carries that cluster's configuration. Nothing here is runnable code, and no part of it is presented as a finished product. `hdfs-migration-demo.sh` shows the commands in the form they are written, as an illustration, and it is not the production script.

## Problem

Moving a large HDFS dataset between clusters takes days, not hours. A plain `distcp` run has no idea what time it is: it starts when you start it and runs until it finishes. A run started in the afternoon is still pushing data at two in the morning, competing with the cluster's own overnight work, and nobody is watching it.

Stopping it by hand is not much better. `distcp` re-reads what it already copied unless you give it the right flags, so a restart can redo a day's worth of transfer. Run it twice on the same day and the second run duplicates work the first one already did, which is how a migration ends up slower than the thing it replaced.

The requirement was a fixed window: 07:00 to 23:00. Outside it, the migration had to be completely off the cluster, not winding down.

## Constraints

1. **Window.** Work happens only between 07:00 and 23:00. By 23:00 the migration is off the cluster, not finishing a file.
2. **Shared cluster.** The migration runs on one named YARN queue, so its resources are accounted for and capped the same way as any other workload on that cluster. It has to clean up after itself on that queue.
3. **Resumable.** A stop at 23:00, a failure, or a manual interruption must not throw away the day's progress.
4. **No duplicate work.** A second run on a day that is already done must not copy that day again.
5. **Progress you can see.** The dataset is laid out by day. "Is this day finished?" needs an answer that does not involve copying the day again to find out.

## Design

Five parts: a window controller, a per-day loop, a size comparison, a state record, and a stop path.

**Window controller.** The script is a single entry point and the first thing it does is read the clock. If there is not enough window left to start another day, it does not start one. At 07:00 it picks up the first unfinished day.

**Per-day loop.** Days are handled one at a time, oldest first, in date order. One day is one `distcp` invocation scoped to that day's directory, so a stop can only ever interrupt one day, and `distcp`'s own resume behaviour applies to that day alone. Nothing is batched across days.

**Size comparison.** Before it starts a day, the script reads two numbers: the size of that day at the source, and the size of that day already at the target. Equal means the day is done and it moves on to the next one. Target smaller than source means the day is incomplete, so the transfer continues. Target larger than source is treated as a problem to look at, not as progress.

**State record.** The script keeps its state on the cluster, one record per day: the day, its status, the size it last saw, and when it last ran. A day marked complete is skipped without touching it. A day marked in progress is resumed, not restarted. That record is what stops a re-run on the same day from duplicating work, and it is what lets the script survive being restarted or moved to another host.

**Stop path.** When the clock reaches 23:00, the first thing the script does is stop the work it started: it kills the YARN jobs that belong to the migration application and then closes the application. Only once the cluster is clean does it write the state record and exit. The order is the point. Closing the application before the containers are released leaves the queue holding resources after the window has closed, which is the exact failure the window exists to prevent.

Each attempt appends one line per day to a log: the day, the two sizes, and the decision the script took.

## How each constraint is handled

| Constraint | What handles it | Why it holds |
| --- | --- | --- |
| Fixed window | Window controller, then the stop path | The clock is checked before any new work starts, and the stop path runs before anything else at 23:00 |
| Shared queue | One queue fixed in the configuration | All work is attributed to that queue, so the cap applies to it and not to the cluster as a whole |
| Resumable | One day per `distcp` invocation, plus the state record | An interruption costs part of one day, and that day resumes rather than restarts |
| No duplicate work | State record | A completed day is skipped on the next run, on the same day or a later one |
| Visible progress | Size comparison | Done or not done is answered from two sizes, without a re-copy |

## Limits

These are the honest edges of the design.

- **Size is a proxy, not proof.** Equal sizes do not mean equal content. A source day that is still being written to, or a file that failed in a way that happens to match the size, will read as complete. The check is cheap; it is not exact.
- **No checksum verification of its own.** It relies on `distcp`'s verification, whatever you configure that to be.
- **The state record is only as good as the record.** Delete it, or point a second copy of the script at the same target, and the "already done" logic falls back to the size comparison and the two runs will fight over the same days.
- **One migration at a time.** It was built to run as a single instance against a single target path.
- **The 23:00 stop is a hard stop.** A day interrupted mid-file resumes from where `distcp` left it, but how much of a large day lands in one night is not guaranteed.
- **Wall clock on the host.** A clock adjustment or a stalled host shortens or lengthens a night.
- **Day granularity is assumed.** A source laid out by day fits. A source that is one flat directory does not.
- **No alerting.** The log and the state record are the only record of what happened, and someone has to look at them.

## Why this is here

The problem is not `distcp`, which does what it says. The problem is running a multi-day transfer on a cluster that has other work to do, with a window that has to be respected on the way in and on the way out. This document is the design I would hand to the next person who has to do the same migration, minus the cluster-specific parts.

If you want to talk through any of it, my contact details are on my profile.
