# v2 runs invalidated by macOS sleep

`harness/sleep_check.py` (pmset log vs. the container log span) shows that these four runs overlapped
an idle sleep of the host Mac. Sleep suspends the Docker VM, so the 45 s hang, heartbeats and
harness timeouts did not run in real time. See `sleep_check.txt`.

- **v2-fixed-bug-restart-3** printed "pass", but the test was void. The Mac slept for 655 s while
  the subtask hung. The JobManager was killed 25 s after wake, and the hung copy ended 6 s later,
  before the replacement was deployed. So there were 0 rejections and no overlap to prevent.
- **v2-fixed-ctl-killall-2** hit a harness TimeoutError ("tm-1 registered") 5 s after wake.
- **v2-fixed-bug-norestart-1** and **v2-fixed-ctl-nohang-1** gave the expected result, but their
  timing spanned a 366 s sleep.

All four were rerun under `caffeinate -i` with the same names in `evidence/step-9/`. These copies
are kept only as a record; none of them counts toward any result.
