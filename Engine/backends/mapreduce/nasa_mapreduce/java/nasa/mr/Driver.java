package nasa.mr;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.CounterGroup;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Entry point of the MapReduce backend. The Python runner calls one sub-command per ETL
 * stage, so the orchestrator times each stage separately:
 *
 *   ingest  INPUT_DIR OUT_DIR                          (stage load)
 *   parse   INGEST_DIR OUT_DIR BATCH_SIZE OFFSETS SPEC_FILE MONTHS   (stage parse)
 *   q1      PARSED_DIR OUT_DIR
 *   q2      PARSED_DIR OUT_DIR                          (two chained jobs)
 *   q3      PARSED_DIR OUT_DIR
 *
 * Generic Hadoop options (-D key=value) come first. Results that the runner needs on stdout
 * are printed as "NASA_LINES <file_seq> <count>" / "NASA_MALFORMED <count>"; Hadoop's own
 * logging goes to stderr.
 */
public class Driver extends Configured implements Tool {
    public static final String CONF_REDUCERS = "nasa.reducers";

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new Driver(), args));
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("usage: Driver {ingest|parse|q1|q2|q3} ...");
            return 2;
        }
        switch (args[0]) {
            case "ingest":
                return ingest(args[1], args[2]);
            case "parse":
                return parse(args[1], args[2], Long.parseLong(args[3]), args[4], args[5], args[6]);
            case "q1":
                return q1(args[1], args[2]);
            case "q2":
                return q2(args[1], args[2]);
            case "q3":
                return q3(args[1], args[2]);
            default:
                System.err.println("unknown sub-command " + args[0]);
                return 2;
        }
    }

    private Job newJob(String name) throws IOException {
        Job job = Job.getInstance(new Configuration(getConf()), "nasa-mapreduce " + name);
        job.setJarByClass(Driver.class);
        return job;
    }

    private int reducers() {
        return Math.max(1, getConf().getInt(CONF_REDUCERS, 2));
    }

    private static int finish(Job job) throws Exception {
        return job.waitForCompletion(true) ? 0 : 1;
    }

    // ---------------------------------------------------------------- load (ingest)
    private int ingest(String input, String output) throws Exception {
        Job job = newJob("ingest");
        job.getConfiguration().set("textinputformat.record.delimiter", "\n");   // LF only, as the reference
        job.setInputFormatClass(OrderedTextInputFormat.class);
        job.setMapperClass(IngestMapper.class);
        job.setNumReduceTasks(0);                                               // map-only
        job.setOutputKeyClass(LineKey.class);
        job.setOutputValueClass(BytesWritable.class);
        job.setOutputFormatClass(SequenceFileOutputFormat.class);
        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));
        if (finish(job) != 0) {
            return 1;
        }
        CounterGroup group = job.getCounters().getGroup(IngestMapper.COUNTER_GROUP);
        for (Counter c : group) {
            System.out.println("NASA_LINES " + c.getName().substring("file_".length()) + " " + c.getValue());
        }
        return 0;
    }

    // ---------------------------------------------------------------- parse + batch statistics
    private int parse(String ingested, String output, long batchSize, String offsets, String specFile,
                      String months) throws Exception {
        Map<String, String> spec = readSpec(specFile);
        Job job = newJob("parse+batch (B=" + batchSize + ")");
        Configuration conf = job.getConfiguration();
        conf.setLong(ParseMapper.CONF_BATCH_SIZE, batchSize);
        conf.set(ParseMapper.CONF_OFFSETS, offsets);
        conf.set(LogParser.CONF_LOG_RE, spec.get("LOG_RE"));
        conf.set(LogParser.CONF_REQUEST_RE, spec.get("REQUEST_RE"));
        conf.set(LogParser.CONF_MONTHS, months);

        job.setInputFormatClass(SequenceFileInputFormat.class);
        job.setMapperClass(ParseMapper.class);
        job.setCombinerClass(SumCombiner.class);
        job.setReducerClass(BatchStatsReducer.class);
        job.setNumReduceTasks(1);                      // one ordered list of batches
        job.setMapOutputKeyClass(IntWritable.class);
        job.setMapOutputValueClass(LongPair.class);
        job.setOutputKeyClass(IntWritable.class);
        job.setOutputValueClass(Text.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        MultipleOutputs.addNamedOutput(job, ParseMapper.PARSED, SequenceFileOutputFormat.class,
                NullWritable.class, LogRecord.class);
        MultipleOutputs.addNamedOutput(job, ParseMapper.MALFORMED, TextOutputFormat.class,
                LongWritable.class, Text.class);
        FileInputFormat.addInputPath(job, new Path(ingested));
        FileOutputFormat.setOutputPath(job, new Path(output));
        if (finish(job) != 0) {
            return 1;
        }
        System.out.println("NASA_MALFORMED " + job.getCounters().findCounter("NASA_PARSE", "MALFORMED").getValue());
        return 0;
    }

    private static Map<String, String> readSpec(String file) throws IOException {
        Map<String, String> spec = new HashMap<>();
        for (String line : Files.readAllLines(Paths.get(file), StandardCharsets.UTF_8)) {
            if (line.trim().isEmpty() || line.startsWith("#")) {
                continue;
            }
            int eq = line.indexOf('=');
            spec.put(line.substring(0, eq).trim(), line.substring(eq + 1));
        }
        if (!spec.containsKey("LOG_RE") || !spec.containsKey("REQUEST_RE")) {
            throw new IOException("LOG_RE / REQUEST_RE missing in " + file);
        }
        return spec;
    }

    private Job queryJob(String name, String parsed, String output) throws IOException {
        Job job = newJob(name);
        job.setInputFormatClass(SequenceFileInputFormat.class);
        FileInputFormat.addInputPath(job, new Path(parsed));
        FileOutputFormat.setOutputPath(job, new Path(output));
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongPair.class);
        job.setCombinerClass(SumCombiner.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        return job;
    }

    // ---------------------------------------------------------------- Q1
    private int q1(String parsed, String output) throws Exception {
        Job job = queryJob("q1_daily_traffic", parsed, output);
        job.setMapperClass(Queries.DailyTrafficMapper.class);
        job.setReducerClass(Queries.DailyTrafficReducer.class);
        job.setNumReduceTasks(1);                      // totally ordered output (date, status)
        job.setOutputFormatClass(TextOutputFormat.class);
        return finish(job);
    }

    // ---------------------------------------------------------------- Q2 (two chained jobs)
    private int q2(String parsed, String output) throws Exception {
        String stats = output + "/resource_stats";
        Job a = queryJob("q2_top_resources [1/2 per-path stats]", parsed, stats);
        a.setMapperClass(Queries.ResourceHostMapper.class);
        a.setPartitionerClass(FieldPrefix.OnePartitioner.class);
        a.setGroupingComparatorClass(FieldPrefix.OneGrouping.class);
        a.setReducerClass(Queries.ResourceStatsReducer.class);
        a.setNumReduceTasks(reducers());
        a.setOutputFormatClass(SequenceFileOutputFormat.class);
        if (finish(a) != 0) {
            return 1;
        }

        Job b = newJob("q2_top_resources [2/2 top 20]");
        b.setInputFormatClass(SequenceFileInputFormat.class);
        FileInputFormat.addInputPath(b, new Path(stats));
        FileOutputFormat.setOutputPath(b, new Path(output + "/top"));
        b.setMapperClass(Queries.TopResourcesMapper.class);
        b.setReducerClass(Queries.TopResourcesReducer.class);
        b.setNumReduceTasks(1);                        // global top 20
        b.setMapOutputKeyClass(NullWritable.class);
        b.setMapOutputValueClass(Text.class);
        b.setOutputKeyClass(NullWritable.class);
        b.setOutputValueClass(Text.class);
        b.setOutputFormatClass(TextOutputFormat.class);
        return finish(b);
    }

    // ---------------------------------------------------------------- Q3
    private int q3(String parsed, String output) throws Exception {
        Job job = queryJob("q3_hourly_errors", parsed, output);
        job.setMapperClass(Queries.HourlyHostMapper.class);
        job.setPartitionerClass(FieldPrefix.TwoPartitioner.class);
        job.setGroupingComparatorClass(FieldPrefix.TwoGrouping.class);
        job.setReducerClass(Queries.HourlyErrorReducer.class);
        job.setNumReduceTasks(1);                      // totally ordered output (date, hour)
        job.setOutputFormatClass(TextOutputFormat.class);
        return finish(job);
    }
}
