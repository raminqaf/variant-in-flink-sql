import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

/**
 * Runs the JSONBench queries against newline-delimited JSON files in Flink batch mode.
 *
 * <p>Usage: Bench &lt;data-dir&gt; &lt;view-sql&gt; &lt;queries.sql&gt; &lt;tries&gt;. The data is read as one
 * STRING column {@code j} through the filesystem connector and the raw format. The view SQL
 * defines {@code bluesky} on top of it, so each setup decides whether rows stay strings or become
 * VARIANT values. Queries are separated by lines starting with {@code -- Q}. Each query runs
 * {@code tries} times in this JVM; the first run's rows are printed so setups can be compared.
 */
public class Bench {

    public static void main(String[] args) throws Exception {
        final String dataDir = args[0];
        final String viewSql = new String(Files.readAllBytes(Paths.get(args[1])));
        final List<String[]> queries = parseQueries(new String(Files.readAllBytes(Paths.get(args[2]))));
        final int tries = Integer.parseInt(args[3]);

        final Configuration conf = new Configuration();
        conf.setString("table.local-time-zone", "UTC");
        // Settings the local cluster needs to finish the queries, not tuning.
        conf.setString("taskmanager.memory.managed.size", "3g");
        conf.setString("taskmanager.memory.network.min", "512m");
        conf.setString("taskmanager.memory.network.max", "512m");
        final TableEnvironment env =
                TableEnvironment.create(
                        EnvironmentSettings.newInstance().inBatchMode().withConfiguration(conf).build());
        env.executeSql(
                "CREATE TABLE bluesky_raw (j STRING) WITH ('connector' = 'filesystem', 'path' = 'file://"
                        + dataDir
                        + "', 'format' = 'raw')");
        env.executeSql(viewSql);

        for (String[] q : queries) {
            for (int t = 1; t <= tries; t++) {
                final long start = System.nanoTime();
                final List<String> rows = new ArrayList<>();
                try (CloseableIterator<Row> it = env.executeSql(q[1]).collect()) {
                    while (it.hasNext()) {
                        rows.add(it.next().toString());
                    }
                }
                final long ms = (System.nanoTime() - start) / 1_000_000;
                System.out.println("TIME " + q[0] + " try=" + t + " ms=" + ms);
                if (t == 1) {
                    for (String r : rows) {
                        System.out.println("ROW " + q[0] + " " + r);
                    }
                }
            }
        }
        System.exit(0);
    }

    private static List<String[]> parseQueries(String text) {
        final List<String[]> out = new ArrayList<>();
        String name = null;
        StringBuilder sql = new StringBuilder();
        for (String line : text.split("\n")) {
            if (line.startsWith("-- Q")) {
                if (name != null) {
                    out.add(new String[] {name, sql.toString().trim().replaceAll(";$", "")});
                }
                name = line.substring(3).trim().split(" ")[0];
                sql = new StringBuilder();
            } else if (name != null) {
                sql.append(line).append('\n');
            }
        }
        if (name != null) {
            out.add(new String[] {name, sql.toString().trim().replaceAll(";$", "")});
        }
        return out;
    }
}
