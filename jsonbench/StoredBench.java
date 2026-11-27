import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.SimpleStreamFormat;
import org.apache.flink.connector.file.src.reader.StreamFormat;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.util.EnvironmentInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.variant.BinaryVariant;
import org.apache.flink.types.variant.BinaryVariantInternalBuilder;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Runs the JSONBench queries on a VARIANT that was parsed once and stored, next to JSON text read
 * through the same reader.
 *
 * <p>The filesystem connector splits files at line breaks, and VARIANT bytes contain line breaks.
 * So this class stores every event as a framed record, a 4-byte length followed by the bytes, and
 * reads the files back with its own reader.
 *
 * <p>{@code prepare <parts-dir> <out-dir>} converts the newline-delimited JSON parts into {@code
 * text/}, which frames the JSON text, and {@code variant/}, which frames the metadata and then the
 * value of the VARIANT that {@code PARSE_JSON} would build. Loading is not timed under JSONBench's
 * rules.
 *
 * <p>{@code bench <dir> <text|variant> <view-sql> <queries.sql> <tries>} registers {@code
 * bluesky_raw} with one column, {@code j STRING} for text or {@code v VARIANT} for variant, and runs
 * the queries like {@link Bench}.
 */
public class StoredBench {

    public static void main(String[] args) throws Exception {
        if (args[0].equals("prepare")) {
            prepare(new File(args[1]), new File(args[2]));
        } else {
            bench(
                    args[1],
                    args[2].equals("variant"),
                    args[3],
                    args[4],
                    Integer.parseInt(args[5]),
                    args.length > 6 ? args[6] : null);
        }
        System.exit(0);
    }

    private static void prepare(File partsDir, File outDir) throws Exception {
        final File textDir = new File(outDir, "text");
        final File variantDir = new File(outDir, "variant");
        Files.createDirectories(textDir.toPath());
        Files.createDirectories(variantDir.toPath());
        final File[] parts = partsDir.listFiles((dir, name) -> name.endsWith(".json"));
        Arrays.sort(parts);
        final ExecutorService pool =
                Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());
        final List<Future<Long>> counts = new ArrayList<>();
        for (File part : parts) {
            counts.add(pool.submit(() -> convert(part, textDir, variantDir)));
        }
        long events = 0;
        for (Future<Long> count : counts) {
            events += count.get();
        }
        pool.shutdown();
        final String done = events + " events in " + parts.length + " parts";
        Files.write(Paths.get(outDir.getPath(), "DONE"), done.getBytes(StandardCharsets.UTF_8));
        System.out.println("INFO prepared " + done);
    }

    private static long convert(File part, File textDir, File variantDir) throws IOException {
        final String name = part.getName().replace(".json", ".bin");
        long events = 0;
        try (BufferedReader in =
                        new BufferedReader(
                                new InputStreamReader(
                                        new FileInputStream(part), StandardCharsets.UTF_8),
                                1 << 20);
                DataOutputStream text = open(new File(textDir, name));
                DataOutputStream variant = open(new File(variantDir, name))) {
            String line;
            while ((line = in.readLine()) != null) {
                final byte[] json = line.getBytes(StandardCharsets.UTF_8);
                // The same call PARSE_JSON makes, so the stored bytes match what the query builds.
                final BinaryVariant v = BinaryVariantInternalBuilder.parseJson(json, false);
                text.writeInt(json.length);
                text.write(json);
                variant.writeInt(v.getMetadata().length);
                variant.write(v.getMetadata());
                variant.writeInt(v.getValue().length);
                variant.write(v.getValue());
                events++;
            }
        }
        return events;
    }

    private static DataOutputStream open(File file) throws IOException {
        return new DataOutputStream(new BufferedOutputStream(new FileOutputStream(file), 1 << 20));
    }

    private static void bench(
            String dir,
            boolean variant,
            String viewFile,
            String queriesFile,
            int tries,
            String readFile)
            throws Exception {
        final String viewSql = new String(Files.readAllBytes(Paths.get(viewFile)));
        final List<String[]> queries =
                Bench.parseQueries(new String(Files.readAllBytes(Paths.get(queriesFile))));

        // The same settings as Bench, in batch mode.
        final Configuration conf = new Configuration();
        conf.setString("table.local-time-zone", "UTC");
        conf.setString("taskmanager.memory.managed.size", "3g");
        conf.setString("taskmanager.memory.network.min", "512m");
        conf.setString("taskmanager.memory.network.max", "512m");
        conf.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);
        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(conf);
        final StreamTableEnvironment tEnv =
                StreamTableEnvironment.create(
                        env,
                        EnvironmentSettings.newInstance().inBatchMode().withConfiguration(conf).build());
        System.out.println(
                "INFO flink="
                        + EnvironmentInformation.getVersion()
                        + " commit="
                        + EnvironmentInformation.getGitCommitIdAbbrev()
                        + " parallelism="
                        + env.getParallelism()
                        + " java="
                        + System.getProperty("java.version"));

        final RowType rowType =
                (RowType)
                        DataTypes.ROW(
                                        variant
                                                ? DataTypes.FIELD("v", DataTypes.VARIANT())
                                                : DataTypes.FIELD("j", DataTypes.STRING()))
                                .getLogicalType();
        final FileSource<RowData> source =
                FileSource.forRecordStreamFormat(
                                new FramedFormat(variant, rowType), new Path("file://" + dir))
                        .build();
        final DataStream<RowData> rows =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "framed");
        tEnv.createTemporaryView("bluesky_raw", tEnv.fromDataStream(rows));
        tEnv.executeSql(viewSql);
        if (readFile != null) {
            Bench.addReads(tEnv, new String(Files.readAllBytes(Paths.get(readFile))), queries);
        }

        for (String[] q : queries) {
            for (int t = 1; t <= tries; t++) {
                final long start = System.nanoTime();
                final List<String> result = Bench.run(tEnv, q[1]);
                final long ms = (System.nanoTime() - start) / 1_000_000;
                System.out.println("TIME " + q[0] + " try=" + t + " ms=" + ms);
                if (t == 1) {
                    for (String r : result) {
                        System.out.println("ROW " + q[0] + " " + r);
                    }
                }
            }
        }
    }

    /** Reads framed records into rows of internal data, so no conversion runs before the query. */
    private static final class FramedFormat extends SimpleStreamFormat<RowData> {

        private static final long serialVersionUID = 1L;

        private final boolean variant;
        private final RowType rowType;

        FramedFormat(boolean variant, RowType rowType) {
            this.variant = variant;
            this.rowType = rowType;
        }

        @Override
        public StreamFormat.Reader<RowData> createReader(
                Configuration config, FSDataInputStream stream) {
            final DataInputStream in = new DataInputStream(new BufferedInputStream(stream, 1 << 16));
            return new StreamFormat.Reader<RowData>() {
                @Override
                public RowData read() throws IOException {
                    final int length;
                    try {
                        length = in.readInt();
                    } catch (EOFException e) {
                        return null;
                    }
                    final byte[] first = new byte[length];
                    in.readFully(first);
                    if (!variant) {
                        return GenericRowData.of(StringData.fromBytes(first));
                    }
                    final byte[] value = new byte[in.readInt()];
                    in.readFully(value);
                    return GenericRowData.of(new BinaryVariant(value, first));
                }

                @Override
                public void close() throws IOException {
                    in.close();
                }
            };
        }

        @Override
        public TypeInformation<RowData> getProducedType() {
            return InternalTypeInfo.of(rowType);
        }
    }
}
