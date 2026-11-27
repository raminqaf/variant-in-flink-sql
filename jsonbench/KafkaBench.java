import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.util.EnvironmentInformation;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;

/**
 * Runs the JSONBench queries on events read from Kafka, in Flink batch mode with the settings of
 * {@link Bench}.
 *
 * <p>{@code load <load.sql> <parts-dir> <bootstrap>} runs the statements of a file in order and
 * waits for each {@code INSERT}. It fills the topics from the parts. Loading is not timed under
 * JSONBench's rules.
 *
 * <p>{@code bench <table.sql> <view.sql> <queries.sql> <tries> <parts-dir> <bootstrap> [read.sql]}
 * creates {@code bluesky_raw} from the table file, defines the view and runs the queries like
 * {@link Bench}. The read file creates a sink, then names each {@code INSERT} into it with a
 * {@code -- R} header. These run after the queries and are timed until the job finishes.
 *
 * <p>The SQL files may use {@code ${parts}} and {@code ${bootstrap}}, which the arguments replace.
 */
public class KafkaBench {

    public static void main(String[] args) throws Exception {
        final boolean load = args[0].equals("load");
        final String parts = load ? args[2] : args[5];
        final String bootstrap = load ? args[3] : args[6];

        final Configuration conf = new Configuration();
        conf.setString("table.local-time-zone", "UTC");
        // Settings the local cluster needs to finish the queries, not tuning.
        conf.setString("taskmanager.memory.managed.size", "3g");
        conf.setString("taskmanager.memory.network.min", "512m");
        conf.setString("taskmanager.memory.network.max", "512m");
        final TableEnvironment env =
                TableEnvironment.create(
                        EnvironmentSettings.newInstance().inBatchMode().withConfiguration(conf).build());
        System.out.println(
                "INFO flink="
                        + EnvironmentInformation.getVersion()
                        + " commit="
                        + EnvironmentInformation.getGitCommitIdAbbrev()
                        + " cores="
                        + Runtime.getRuntime().availableProcessors()
                        + " java="
                        + System.getProperty("java.version"));

        if (load) {
            for (String statement : Bench.statements(read(args[1], parts, bootstrap))) {
                final long start = System.nanoTime();
                env.executeSql(statement).await();
                if (statement.startsWith("INSERT")) {
                    final long s = (System.nanoTime() - start) / 1_000_000_000;
                    System.out.println("INFO loaded in " + s + " s: " + statement.split("\n")[0]);
                }
            }
            System.exit(0);
        }

        for (String statement : Bench.statements(read(args[1], parts, bootstrap))) {
            env.executeSql(statement);
        }
        env.executeSql(read(args[2], parts, bootstrap));
        final List<String[]> queries = Bench.parseQueries(read(args[3], parts, bootstrap));
        if (args.length > 7) {
            Bench.addReads(env, read(args[7], parts, bootstrap), queries);
        }
        final int tries = Integer.parseInt(args[4]);
        for (String[] q : queries) {
            for (int t = 1; t <= tries; t++) {
                final long start = System.nanoTime();
                final List<String> rows = Bench.run(env, q[1]);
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

    private static String read(String file, String parts, String bootstrap) throws Exception {
        return new String(Files.readAllBytes(Paths.get(file)), StandardCharsets.UTF_8)
                .replace("${parts}", parts)
                .replace("${bootstrap}", bootstrap);
    }
}
