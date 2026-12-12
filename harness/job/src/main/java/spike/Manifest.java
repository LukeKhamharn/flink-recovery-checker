package spike;

import java.io.BufferedReader;
import java.io.FileReader;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The frozen input: row i of manifest.jsonl, written by the harness before submission. */
final class Manifest {
    static final class Row { String split; long seq; String key; long delta; }
    private static volatile Row[] rows;
    private static final Pattern P = Pattern.compile(
            "\\{\"split\": \"(\\w+)\", \"seq\": (\\d+), \"key\": \"([\\w-]+)\", \"delta\": (-?\\d+)\\}");

    static Row get(String path, long i) {
        Row[] r = rows;
        if (r == null) {
            synchronized (Manifest.class) {
                if (rows == null) rows = load(path);
                r = rows;
            }
        }
        return r[(int) i];
    }

    private static Row[] load(String path) {
        List<Row> out = new ArrayList<>();
        try (BufferedReader in = new BufferedReader(new FileReader(path))) {
            for (String line; (line = in.readLine()) != null; ) {
                Matcher m = P.matcher(line);
                if (!m.matches()) throw new IllegalStateException("bad manifest line: " + line);
                Row row = new Row();
                row.split = m.group(1); row.seq = Long.parseLong(m.group(2));
                row.key = m.group(3); row.delta = Long.parseLong(m.group(4));
                out.add(row);
            }
        } catch (java.io.IOException e) {
            throw new RuntimeException(e);
        }
        return out.toArray(new Row[0]);
    }
}
