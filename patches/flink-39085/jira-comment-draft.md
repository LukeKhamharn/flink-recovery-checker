DRAFT, for Lucas to review and post on FLINK-39085 under his own account. Not posted.

---

I can confirm the duplication, and it is not harmless. With an exactly-once FileSink and the default
row-format rolling policy, the stale attempt corrupts **committed** output of a job that finishes
normally.

Setup:
- Flink 2.3.1 (`flink:2.3.1-java17`), ZooKeeper HA, an active and a standby JobManager, one
  TaskManager.
- Job: `source -> keyBy -> map -> FileSink` (row format, `DefaultRollingPolicy`).
- One map subtask hangs in user code that ignores interrupts (45 s) right after checkpoint 3.
- I SIGKILL the active JobManager. The standby recovers the job from checkpoint 3, and the
  TaskManager survives.

What happens:
1. The old attempt is marked FAILED, but its thread is still in user code. The new attempt is
   deployed into the same slot (same allocation id).
2. The new attempt resumes the same in-progress part file (same inode, truncated to the checkpointed
   offset), keeps writing, and commits it at end of input (rename, same inode).
3. The old attempt wakes up (in one run 134 ms after the job reached FINISHED), emits the record it
   was holding, and the chained writer writes it at its old file offset, inside the committed file.

Result on stock 2.3.1:
- In 8 of 8 runs where the attempts overlapped, a committed part file was written after the job had
  finished. Its mtime equals the old attempt's wake-up time within 2 ms.
- In 6 of 8, the bytes were visibly corrupted: garbled lines such as
  `{"spl{"split":"A","seq":2596,...}`, 1–2 rows lost per run, and one duplicate. In the other 2,
  the replay order happened to put the identical row at that offset.
- Controls stayed correct:
  - no hang: 3/3;
  - hang with `OnCheckpointRollingPolicy`: 3/3, although the attempts still overlapped, because no
    in-progress file is resumed;
  - JobManager and TaskManager both killed: 3/3.

To your question: I think the TaskExecutor should reject the new deployment while an attempt of the
same subtask from a **previous execution graph** is still in its slot table. I tried this in
`TaskSlotTableImpl.addTask`, with a getter for `ExecutionAttemptID#executionGraphId`.
- Attempts within one execution graph (speculative execution) are unaffected.
- With a restart strategy, the deployment is retried until the stale attempt has terminated, and
  the job then restores correctly: 3/3, no overlap, output exact.
- Without a restart strategy, the job fails loudly instead of corrupting: 3/3.
- `org.apache.flink.runtime.taskexecutor` tests pass (169/169), including a new regression test.
  Four tests in `TaskExecutorSubmissionTest` needed distinct vertex ids, because they used two task
  ids that differed only in a random execution graph id.

Would this direction be acceptable? If so, I'd like to be assigned and open a PR against master.
Details and raw evidence: https://github.com/LukeKhamharn/flink-recovery-checker (`step-9-flink-39085.md`)
