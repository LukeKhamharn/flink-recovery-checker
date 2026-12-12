package spike;

import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.filesystem.FileStateHandle;
import org.apache.flink.runtime.state.StreamStateHandle;

import java.io.DataInputStream;
import java.io.FileInputStream;

/** Prints every file path the checkpoint's keyed shared state references, as Flink resolves it. */
public class SharedStatePaths {
    public static void main(String[] args) throws Exception {
        String dir = args[0]; // the chk-N or savepoint directory (absolute path)
        try (DataInputStream in = new DataInputStream(new FileInputStream(dir + "/_metadata"))) {
            CheckpointMetadata md = Checkpoints.loadCheckpointMetadata(in,
                    SharedStatePaths.class.getClassLoader(), "file:" + dir);
            System.out.println("{\"checkpoint_id\":" + md.getCheckpointId() + "}");
            long inN = 0, outN = 0, bytes = 0;
            for (OperatorState os : md.getOperatorStates())
                for (OperatorSubtaskState st : os.getSubtaskStates().values()) {
                    for (var h : st.getInputChannelState()) { inN++; bytes += h.getStateSize(); }
                    for (var h : st.getResultSubpartitionState()) { outN++; bytes += h.getStateSize(); }
                }
            // In-flight (channel) state exists only in unaligned checkpoints: read from _metadata itself.
            System.out.println("{\"channel_state\":{\"input_handles\":" + inN + ",\"output_handles\":" + outN + ",\"bytes\":" + bytes + "}}");
            for (OperatorState os : md.getOperatorStates()) {
                for (var e : os.getSubtaskStates().entrySet()) {
                    OperatorSubtaskState st = e.getValue();
                    for (KeyedStateHandle k : st.getManagedKeyedState()) {
                        if (!(k instanceof IncrementalRemoteKeyedStateHandle h)) {
                            System.out.println("{\"subtask\":" + e.getKey() + ",\"handle\":\"" + k.getClass().getSimpleName() + "\"}");
                            continue;
                        }
                        for (var s : h.getSharedState()) {
                            StreamStateHandle sh = s.getHandle();
                            String p = sh instanceof FileStateHandle f ? f.getFilePath().toString() : sh.getClass().getSimpleName();
                            System.out.println("{\"operator\":\"" + os.getOperatorID() + "\",\"subtask\":" + e.getKey()
                                    + ",\"local\":\"" + s.getLocalPath() + "\",\"path\":\"" + p + "\",\"handle\":\"" + sh.getClass().getSimpleName() + "\"}");
                        }
                    }
                }
            }
        }
    }
}
