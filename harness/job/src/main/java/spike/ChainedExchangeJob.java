package spike;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.Encoder;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.BasePathBucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * FLINK-41456 shape, end to end on a real cluster:
 *   source(sp) -> map(mp, slow) -> FileSink(mp), the source->map edge declared WITHOUT a partitioner.
 * With sp != mp Flink materializes it as a rebalance and an unaligned checkpoint persists its
 * in-flight buffers. Restoring with sp == mp turns it into a forward edge chained into one task that
 * starts at the source. Exactly-once contract: every number 0..n-1 is committed exactly once.
 *
 * args: n runDir sourceParallelism mapParallelism mapDelayMicros intervalMs
 */
public class ChainedExchangeJob {
    static final Logger LOG = LoggerFactory.getLogger(ChainedExchangeJob.class);

    public static void main(String[] args) throws Exception {
        long n = Long.parseLong(args[0]);
        String runDir = args[1];
        int sp = Integer.parseInt(args[2]), mp = Integer.parseInt(args[3]);
        long delayMicros = Long.parseLong(args[4]);
        long intervalMs = Long.parseLong(args[5]);

        Configuration c = new Configuration();
        c.set(StateBackendOptions.STATE_BACKEND, "hashmap");
        c.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        c.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, "file://" + runDir + "/checkpoints");
        c.set(CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION, ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        c.set(CheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofMillis(intervalMs));
        c.set(CheckpointingOptions.CHECKPOINTING_CONSISTENCY_MODE, CheckpointingMode.EXACTLY_ONCE);
        c.set(CheckpointingOptions.ENABLE_UNALIGNED, true);
        c.set(CheckpointingOptions.ALIGNED_CHECKPOINT_TIMEOUT, Duration.ZERO);
        c.set(RestartStrategyOptions.RESTART_STRATEGY, "none");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(c);
        FileSink<Long> sink = FileSink.forRowFormat(new Path("file://" + runDir + "/sink"),
                        (Encoder<Long>) (v, out) -> { out.write(Long.toString(v).getBytes("UTF-8")); out.write('\n'); })
                .withBucketAssigner(new BasePathBucketAssigner<>())
                .withRollingPolicy(OnCheckpointRollingPolicy.build())
                .build();

        env.fromSequence(0, n - 1).setParallelism(sp).uid("source").name("source")
                .map(new Slow(delayMicros)).setParallelism(mp).uid("map").name("map")  // no explicit partitioner
                .sinkTo(sink).setParallelism(mp).uid("sink").name("sink");
        env.execute("chained-exchange");
    }

    static final class Slow extends RichMapFunction<Long, Long> {
        final long micros; transient long seen;
        Slow(long micros) { this.micros = micros; }
        @Override public Long map(Long v) throws Exception {
            if (seen++ == 0) LOG.info("EVIDENCE MAP_FIRST subtask={} value={}", getRuntimeContext().getTaskInfo().getIndexOfThisSubtask(), v);
            if (micros > 0) Thread.sleep(micros / 1000, (int) (micros % 1000) * 1000);
            return v;
        }
    }
}
