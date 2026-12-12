package spike;

import org.apache.flink.state.rocksdb.RocksDBOptionsFactory;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import java.util.Collection;

/** Same as the upstream FLINK-39964 regression fixture: keep claimed savepoint SSTs alive. */
public class DisableAutoCompaction implements RocksDBOptionsFactory {
    private static final long serialVersionUID = 1L;
    @Override public DBOptions createDBOptions(DBOptions o, Collection<AutoCloseable> h) { return o; }
    @Override public ColumnFamilyOptions createColumnOptions(ColumnFamilyOptions o, Collection<AutoCloseable> h) {
        return o.setDisableAutoCompactions(true);
    }
}
