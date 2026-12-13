Runs Flink 2.3.1's own `org.apache.flink.runtime.taskexecutor` tests (compiled, from the published
`flink-runtime-2.3.1-tests.jar`) against the patched classes, without building Flink:
- `src/main/java`: the 3 patched files (`ExecutionAttemptID`, `TaskSlotTableImpl`, `TaskExecutor`)
  from `../fix-39085-v2-2.3.1.diff`. They shadow the stock classes on the test classpath.
- `src/test/java`: `TaskSlotTableImplTest` with the 3 new tests, and `TaskExecutorSubmissionTest`
  with distinct vertex ids (see the `../tests-*.diff` files).

Command: `JAVA_HOME=<JDK 21> mvn test '-Dtest=org.apache.flink.runtime.taskexecutor.**.*Test'`
(JDK 25 breaks Mockito's inline mocking of the Flink classes.)

Result on 2026-12-12:
- With the fix: 169/169 pass.
- Stock: 168/169. The only failure is the new regression test.
