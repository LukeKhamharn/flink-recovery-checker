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
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.BasePathBucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Duration;

/**
 * FLINK-41456 follow-up shape (side output of a chain that gets split on restore):
 *   source(2) -> map(2) -> FileSink(sinkP)                 main output, chained while sinkP == 2
 *                  \-> side output -> sideMap(1, slow) -> FileSink(1)   rebalance, backpressured
 * With unaligned checkpoints the side edge's output buffers are persisted. Flink stores the in-flight
 * output data of a chain on its tail operator (the sink). Restoring with sinkP != 2 splits the chain
 * between map and sink, so the vertex that holds that state no longer produces the side edge.
 * Exactly-once contract: every number 0..n-1 is committed exactly once to sink/ AND to sink-side/.
 *
 * args: n runDir sinkParallelism sideDelayMicros intervalMs
 */
public class SideOutputChainJob {
    static final OutputTag<Long> SIDE = new OutputTag<Long>("side") {};

    public static void main(String[] args) throws Exception {
        long n = Long.parseLong(args[0]);
        String runDir = args[1];
        int sinkP = Integer.parseInt(args[2]);
        long sideDelayMicros = Long.parseLong(args[3]);
        long intervalMs = Long.parseLong(args[4]);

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
        SingleOutputStreamOperator<Long> main = env.fromSequence(0, n - 1).setParallelism(2).uid("source").name("source")
                .process(new Split()).setParallelism(2).uid("map").name("map");
        main.sinkTo(sink(runDir + "/sink")).setParallelism(sinkP).uid("sink").name("sink");
        main.getSideOutput(SIDE)
                .map(new Slow(sideDelayMicros)).setParallelism(1).uid("side-map").name("side-map")
                .sinkTo(sink(runDir + "/sink-side")).setParallelism(1).uid("side-sink").name("side-sink");
        env.execute("side-output-chain");
    }

    static FileSink<Long> sink(String dir) {
        return FileSink.forRowFormat(new Path("file://" + dir),
                        (Encoder<Long>) (v, out) -> { out.write(Long.toString(v).getBytes("UTF-8")); out.write('\n'); })
                .withBucketAssigner(new BasePathBucketAssigner<>())
                .withRollingPolicy(OnCheckpointRollingPolicy.build())
                .build();
    }

    static final class Split extends ProcessFunction<Long, Long> {
        @Override public void processElement(Long v, Context ctx, Collector<Long> out) {
            out.collect(v);
            ctx.output(SIDE, v);
        }
    }

    static final class Slow extends RichMapFunction<Long, Long> {
        final long micros;
        Slow(long micros) { this.micros = micros; }
        @Override public Long map(Long v) throws Exception {
            if (micros > 0) Thread.sleep(micros / 1000, (int) (micros % 1000) * 1000);
            return v;
        }
    }
}
