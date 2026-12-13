package spike;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.Encoder;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.StateChangelogOptions;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.state.rocksdb.RocksDBConfigurableOptions;
import org.apache.flink.state.rocksdb.RocksDBOptions;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.BasePathBucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.DefaultRollingPolicy;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.core.execution.CheckpointingMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.PrintStream;
import java.time.Duration;

/**
 * Event i in [0, N) is row i of the manifest.jsonl the harness writes and hashes before submission.
 * The job reads split, seq, key and delta from that file; oracle.py recomputes expected sums from it.
 */
public class RecoveryJob {
    static final Logger LOG = LoggerFactory.getLogger("spike.Evidence");

    public static void main(String[] args) throws Exception {
        long n = Long.parseLong(args[0]);
        int keys = Integer.parseInt(args[1]);
        String runDir = args[2];
        long throttleMicros = Long.parseLong(args[3]);
        final String manifest = args[4];
        // Optional step-3 knobs: checkpoint interval and timeout (ms), and one delayed acknowledgment:
        // the sum subtask <faultSubtask> sleeps <delayMs> inside snapshotState for checkpoint <faultCkpt>.
        long intervalMs = args.length > 5 ? Long.parseLong(args[5]) : Duration.ofHours(6).toMillis();
        long timeoutMs = args.length > 6 ? Long.parseLong(args[6]) : Duration.ofMinutes(10).toMillis();
        long faultCkpt = args.length > 7 ? Long.parseLong(args[7]) : -1;
        int faultSubtask = args.length > 8 ? Integer.parseInt(args[8]) : -1;
        long delayMs = args.length > 9 ? Long.parseLong(args[9]) : 0;
        // "ack": delay inside snapshotState (late acknowledgment). "notify": delay inside
        // notifyCheckpointComplete, so the harness can cancel the job before the chain finishes
        // processing that completion notification.
        String faultKind = args.length > 10 ? args[10] : "ack";
        int parallelism = args.length > 11 ? Integer.parseInt(args[11]) : 2;
        boolean unaligned = args.length > 12 && Boolean.parseBoolean(args[12]);
        // Per-record delay in the keyed sum: makes it slower than the source so input channels fill
        // (backpressure) and an unaligned checkpoint must persist in-flight records.
        long sumDelayMicros = args.length > 13 ? Long.parseLong(args[13]) : 0;

        Configuration c = new Configuration();
        c.set(StateBackendOptions.STATE_BACKEND, "rocksdb");
        c.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, true);
        c.set(StateChangelogOptions.ENABLE_STATE_CHANGE_LOG, false);
        // Optional newer features (arg 14, comma list): filemerge = checkpoint file merging (FLIP-306),
        // ingest = RocksDB ingest-DB restore mode for rescaling. Off by default (steps 2-6).
        String features = args.length > 14 ? args[14] : "";
        c.set(CheckpointingOptions.FILE_MERGING_ENABLED, features.contains("filemerge"));
        c.set(RocksDBConfigurableOptions.USE_INGEST_DB_RESTORE_MODE, features.contains("ingest"));
        System.out.println("EVIDENCE FEATURES " + features);
        // Optional relay after the sum (args 15, 16): a pass-through map with its own parallelism and
        // per-record delay, joined to sum WITHOUT an explicit partitioner. Different parallelism ->
        // rebalance exchange; equal parallelism -> forward, chained into the sum's vertex (FLINK-41456).
        int relayParallelism = args.length > 15 ? Integer.parseInt(args[15]) : 0;
        long relayDelayMicros = args.length > 16 ? Long.parseLong(args[16]) : 0;
        c.set(RocksDBOptions.OPTIONS_FACTORY, DisableAutoCompaction.class.getName());
        c.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, "file://" + runDir + "/checkpoints");
        c.set(CheckpointingOptions.SAVEPOINT_DIRECTORY, "file://" + runDir + "/savepoints");
        c.set(CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                org.apache.flink.configuration.ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        c.set(CheckpointingOptions.FS_SMALL_FILE_THRESHOLD, MemorySize.ZERO);
        if (features.contains("restart")) {  // FLINK-39085 fix test: retry a rejected deployment
            c.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
            c.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 60);
            c.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofSeconds(2));
        } else {
            c.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        }
        // Periodic checkpoints effectively off: the harness triggers every checkpoint itself.
        c.set(CheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofMillis(intervalMs));
        c.set(CheckpointingOptions.CHECKPOINTING_TIMEOUT, Duration.ofMillis(timeoutMs));
        // An expired checkpoint must not fail the job: the fault is transient and should heal.
        c.set(CheckpointingOptions.TOLERABLE_FAILURE_NUMBER, 100);
        c.set(CheckpointingOptions.ENABLE_UNALIGNED, unaligned);
        if (unaligned) c.set(CheckpointingOptions.ALIGNED_CHECKPOINT_TIMEOUT, Duration.ZERO);
        c.set(CheckpointingOptions.CHECKPOINTING_CONSISTENCY_MODE, CheckpointingMode.EXACTLY_ONCE);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(c);
        env.setParallelism(parallelism);
        env.setMaxParallelism(128);

        // s3sink: write the sink to S3 (bucket "spike", key prefix = run dir) through flink-s3-fs-hadoop,
        // whose recoverable writer resumes in-progress files via multipart uploads instead of truncate+append.
        // hdfssink: HDFS (namenode reachable as "namenode"); HadoopRecoverableWriter resumes by lease recovery,
        // truncate and append.
        String sinkBase = features.contains("s3sink") ? "s3://spike" + runDir + "/sink"
                : features.contains("hdfssink") ? "hdfs://namenode:8020/spike" + runDir + "/sink"
                : "file://" + runDir + "/sink";
        System.out.println("EVIDENCE SINK_BASE " + sinkBase);
        FileSink<String> sink = FileSink.forRowFormat(new Path(sinkBase),
                        (Encoder<String>) (row, out) -> { out.write(row.getBytes("UTF-8")); out.write('\n'); })
                .withBucketAssigner(new BasePathBucketAssigner<>())
                .withRollingPolicy(features.contains("defaultroll")
                        // Flink's default row-format policy: part files stay in progress across checkpoints
                        // and a restore RESUMES the same in-progress file (truncate to the checkpointed offset).
                        ? DefaultRollingPolicy.builder().withMaxPartSize(MemorySize.ofMebiBytes(256))
                                .withRolloverInterval(Duration.ofHours(1)).withInactivityInterval(Duration.ofHours(1)).build()
                        : OnCheckpointRollingPolicy.build())
                .build();

        // Source and throttle are pinned to 2 so each source range is exactly one logical split
        // (A = first half, B = second half) and per-key order is preserved up to keyBy, whatever
        // parallelism the keyed sum -> sink chain runs at. (Step 4b: at 3 the ranges cut split A.)
        SingleOutputStreamOperator<String> summed = env.fromSequence(0, n - 1).setParallelism(2).uid("source").name("source")
                .map(new Throttle(throttleMicros)).setParallelism(2).uid("throttle").name("throttle")
                .keyBy(i -> Manifest.get(manifest, i).key)
                .map(new Sum(manifest, n, faultCkpt, faultSubtask, delayMs, faultKind, sumDelayMicros)).uid("sum").name("sum");
        if (relayParallelism > 0) {
            summed = summed.map(new Throttle(relayDelayMicros)::relay).returns(String.class)
                    .setParallelism(relayParallelism).uid("relay").name("relay");
            summed.sinkTo(sink).setParallelism(relayParallelism).uid("sink").name("sink");
        } else {
            summed.sinkTo(sink).uid("sink").name("sink");
        }
        env.execute("recovery-spike");
    }


    static final class Throttle implements MapFunction<Long, Long> {
        final long micros;
        Throttle(long micros) { this.micros = micros; }
        @Override public Long map(Long v) throws Exception {
            if (micros > 0) Thread.sleep(micros / 1000, (int) (micros % 1000) * 1000);
            return v;
        }
        String relay(String row) throws Exception {
            if (micros > 0) Thread.sleep(micros / 1000, (int) (micros % 1000) * 1000);
            return row;
        }
    }

    static final class Sum extends RichMapFunction<Long, String>
            implements CheckpointedFunction, org.apache.flink.api.common.state.CheckpointListener {
        final String manifest; final long n; final long faultCkpt, delayMs; final int faultSubtask; final String faultKind; final long sumDelayMicros;
        transient ValueState<Long> total;
        transient boolean restored, probed, busyArmed, hangArmed;
        transient String instance;  // unique per operator instance: tells a lingering old copy from its replacement
        transient long processed;
        Sum(String manifest, long n, long faultCkpt, int faultSubtask, long delayMs, String faultKind, long sumDelayMicros) {
            this.manifest = manifest; this.n = n; this.faultKind = faultKind; this.sumDelayMicros = sumDelayMicros;
            this.faultCkpt = faultCkpt; this.faultSubtask = faultSubtask; this.delayMs = delayMs;
        }

        @Override public void initializeState(FunctionInitializationContext ctx) {
            restored = ctx.isRestored();
            instance = java.util.UUID.randomUUID().toString().substring(0, 8);
            LOG.info("EVIDENCE SUM_INITIALIZED subtask={} restored={} instance={}",
                    getRuntimeContext().getTaskInfo().getIndexOfThisSubtask(), restored, instance);
        }
        @Override public void snapshotState(FunctionSnapshotContext ctx) throws Exception {
            int sub = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
            int attempt = getRuntimeContext().getTaskInfo().getAttemptNumber();
            LOG.info("EVIDENCE SNAPSHOT checkpoint={} subtask={} attempt={}", ctx.getCheckpointId(), sub, attempt);
            if (faultKind.equals("ack") && ctx.getCheckpointId() == faultCkpt && sub == faultSubtask && attempt == 0) {
                LOG.info("EVIDENCE FAULT_DELAY_ACK_BEGIN checkpoint={} subtask={} delay_ms={}", faultCkpt, sub, delayMs);
                Thread.sleep(delayMs);
                LOG.info("EVIDENCE FAULT_DELAY_ACK_END checkpoint={} subtask={}", faultCkpt, sub);
            }
            if (faultKind.equals("busy") && ctx.getCheckpointId() == faultCkpt && sub == faultSubtask && attempt == 0) {
                busyArmed = true;  // block the task thread on the next record, before K's completion arrives
            }
        }

        @Override public void notifyCheckpointComplete(long id) throws Exception {
            int sub = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
            LOG.info("EVIDENCE NOTIFY_COMPLETE checkpoint={} subtask={}", id, sub);
            if (faultKind.equals("hang") && id == faultCkpt && sub == faultSubtask && !restored) {
                hangArmed = true;  // FLINK-39085: the next record hangs in user code that ignores interrupts
            }
            if (faultKind.equals("notify") && id == faultCkpt && sub == faultSubtask
                    && getRuntimeContext().getTaskInfo().getAttemptNumber() == 0) {
                LOG.info("EVIDENCE FAULT_DELAY_NOTIFY_BEGIN checkpoint={} subtask={} delay_ms={}", id, sub, delayMs);
                try {
                    Thread.sleep(delayMs);
                    LOG.info("EVIDENCE FAULT_DELAY_NOTIFY_END checkpoint={} subtask={}", id, sub);
                } catch (InterruptedException e) {
                    LOG.info("EVIDENCE FAULT_DELAY_NOTIFY_INTERRUPTED checkpoint={} subtask={}", id, sub);
                    throw e;
                }
            }
        }

        @Override public void notifyCheckpointAborted(long id) {
            LOG.info("EVIDENCE NOTIFY_ABORTED checkpoint={} subtask={}", id,
                    getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
        }

        @Override public void open(org.apache.flink.api.common.functions.OpenContext oc) {
            total = getRuntimeContext().getState(new ValueStateDescriptor<>("total", BasicTypeInfo.LONG_TYPE_INFO));
        }

        @Override public String map(Long i) throws Exception {
            if (hangArmed) {
                hangArmed = false;
                int sub0 = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
                LOG.info("EVIDENCE FAULT_HANG_BEGIN after_checkpoint={} subtask={} instance={} delay_ms={} record={}",
                        faultCkpt, sub0, instance, delayMs, i);
                long end = System.currentTimeMillis() + delayMs; int interrupts = 0;
                while (System.currentTimeMillis() < end) {  // like a blocking client call that swallows interrupts
                    try { Thread.sleep(Math.max(1, end - System.currentTimeMillis())); }
                    catch (InterruptedException e) { interrupts++; }
                }
                LOG.info("EVIDENCE FAULT_HANG_END after_checkpoint={} subtask={} instance={} interrupts_ignored={} record={}",
                        faultCkpt, sub0, instance, interrupts, i);
            }
            if (busyArmed) {
                busyArmed = false;
                int sub0 = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
                LOG.info("EVIDENCE FAULT_BUSY_BEGIN after_checkpoint={} subtask={} delay_ms={}", faultCkpt, sub0, delayMs);
                try {
                    Thread.sleep(delayMs);
                    LOG.info("EVIDENCE FAULT_BUSY_END after_checkpoint={} subtask={}", faultCkpt, sub0);
                } catch (InterruptedException e) {
                    LOG.info("EVIDENCE FAULT_BUSY_INTERRUPTED after_checkpoint={} subtask={}", faultCkpt, sub0);
                    throw e;
                }
            }
            if (sumDelayMicros > 0) Thread.sleep(sumDelayMicros / 1000, (int) (sumDelayMicros % 1000) * 1000);
            Manifest.Row row = Manifest.get(manifest, i);
            long next = (total.value() == null ? 0L : total.value()) + row.delta;
            total.update(next);
            String s = row.split; long q = row.seq;
            int sub = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
            if (!probed) {
                probed = true;
                LOG.info("EVIDENCE PROGRESS subtask={} restored={} first_split={} first_seq={}", sub, restored, s, q);
            }
            if (++processed % 2000 == 0) {
                LOG.info("EVIDENCE TICK subtask={} restored={} processed={} split={} seq={}", sub, restored, processed, s, q);
            }
            if (i == n - 1 || !Manifest.get(manifest, i + 1).split.equals(s)) {
                LOG.info("EVIDENCE SPLIT_LAST_SEEN subtask={} split={} seq={}", sub, s, q);
            }
            return "{\"split\":\"" + s + "\",\"seq\":" + q + ",\"key\":\"" + row.key + "\",\"value\":" + next + ",\"sub\":" + sub + "}";
        }
    }
}
