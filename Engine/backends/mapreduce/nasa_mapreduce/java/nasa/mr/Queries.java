package nasa.mr;

import java.io.IOException;
import java.util.Comparator;
import java.util.Locale;
import java.util.TreeSet;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Mappers and reducers of the three mandatory queries. All of them read the parsed
 * SequenceFile (valid records only) written by the parse stage.
 *
 * Final outputs are tab-separated text, one result row per line, in the required order:
 *   Q1  log_date, status_code, request_count, total_bytes
 *   Q2  resource_path, request_count, total_bytes, distinct_host_count   (top 20)
 *   Q3  log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts
 */
public final class Queries {
    private Queries() {
    }

    private static String suffixAfterTabs(String s, int tabs) {
        int i = -1;
        for (int k = 0; k < tabs; k++) {
            i = s.indexOf('\t', i + 1);
        }
        return s.substring(i + 1);
    }

    // =====================================================================================
    // Q1 Daily traffic: GROUP BY log_date, status_code -> COUNT(*), SUM(bytes)
    // Key "YYYY-MM-DD<TAB>SSS" (status is 3 digits), so Text order = (date, status) order.
    // =====================================================================================

    public static class DailyTrafficMapper extends Mapper<NullWritable, LogRecord, Text, LongPair> {
        private final Text key = new Text();
        private final LongPair value = new LongPair();

        @Override
        protected void map(NullWritable k, LogRecord r, Context context) throws IOException, InterruptedException {
            key.set(r.logDate + "\t" + String.format(Locale.ROOT, "%03d", r.statusCode));
            context.write(key, value.set(1, r.bytesTransferred));
        }
    }

    public static class DailyTrafficReducer extends Reducer<Text, LongPair, Text, Text> {
        private final Text out = new Text();

        @Override
        protected void reduce(Text key, Iterable<LongPair> values, Context context) throws IOException, InterruptedException {
            long requests = 0;
            long bytes = 0;
            for (LongPair v : values) {
                requests += v.a;
                bytes += v.b;
            }
            out.set(requests + "\t" + bytes);
            context.write(key, out);
        }
    }

    // =====================================================================================
    // Q2 step 1: per resource_path -> COUNT(*), SUM(bytes), COUNT(DISTINCT host)
    // Composite key "path<TAB>host" + secondary sort (FieldPrefix.One*): one reduce() call per
    // path, hosts arrive sorted, distinct hosts = number of host changes. NULL paths skipped.
    // =====================================================================================

    public static class ResourceHostMapper extends Mapper<NullWritable, LogRecord, Text, LongPair> {
        private final Text key = new Text();
        private final LongPair value = new LongPair();

        @Override
        protected void map(NullWritable k, LogRecord r, Context context) throws IOException, InterruptedException {
            if (r.resourcePath == null) {
                return;
            }
            key.set(r.resourcePath + "\t" + r.host);
            context.write(key, value.set(1, r.bytesTransferred));
        }
    }

    public static class ResourceStatsReducer extends Reducer<Text, LongPair, Text, Text> {
        private final Text path = new Text();
        private final Text out = new Text();

        @Override
        protected void reduce(Text key, Iterable<LongPair> values, Context context) throws IOException, InterruptedException {
            long requests = 0;
            long bytes = 0;
            long distinctHosts = 0;
            String previousHost = null;
            String first = key.toString();
            path.set(first.substring(0, first.indexOf('\t')));
            for (LongPair v : values) {          // Hadoop advances `key` together with the values
                String host = suffixAfterTabs(key.toString(), 1);
                if (!host.equals(previousHost)) {
                    distinctHosts++;
                    previousHost = host;
                }
                requests += v.a;
                bytes += v.b;
            }
            out.set(requests + "\t" + bytes + "\t" + distinctHosts);
            context.write(path, out);
        }
    }

    // =====================================================================================
    // Q2 step 2: global top 20 by request_count DESC, resource_path ASC (tie-break).
    // Each mapper keeps its local top 20 and emits it in cleanup(); ONE reducer merges.
    // =====================================================================================

    public static final String CONF_TOP_N = "nasa.top.n";

    static final class Ranked {
        final String path;
        final long requests;
        final String line;

        Ranked(String path, long requests, String line) {
            this.path = path;
            this.requests = requests;
            this.line = line;
        }
    }

    static final Comparator<Ranked> RANK_ORDER = (x, y) -> {
        int c = Long.compare(y.requests, x.requests);    // request_count DESC
        return c != 0 ? c : x.path.compareTo(y.path);   // resource_path ASC (code point order)
    };

    static void offer(TreeSet<Ranked> top, int n, Ranked r) {
        top.add(r);
        if (top.size() > n) {
            top.pollLast();
        }
    }

    public static class TopResourcesMapper extends Mapper<Text, Text, NullWritable, Text> {
        private final TreeSet<Ranked> top = new TreeSet<>(RANK_ORDER);
        private int n;

        @Override
        protected void setup(Context context) {
            n = context.getConfiguration().getInt(CONF_TOP_N, 20);
        }

        @Override
        protected void map(Text path, Text stats, Context context) {
            String p = path.toString();
            String s = stats.toString();
            long requests = Long.parseLong(s.substring(0, s.indexOf('\t')));
            offer(top, n, new Ranked(p, requests, p + "\t" + s));
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            for (Ranked r : top) {
                context.write(NullWritable.get(), new Text(r.line));
            }
        }
    }

    public static class TopResourcesReducer extends Reducer<NullWritable, Text, NullWritable, Text> {
        @Override
        protected void reduce(NullWritable k, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            int n = context.getConfiguration().getInt(CONF_TOP_N, 20);
            TreeSet<Ranked> top = new TreeSet<>(RANK_ORDER);
            for (Text v : values) {
                String line = v.toString();
                String[] f = line.split("\t");
                offer(top, n, new Ranked(f[0], Long.parseLong(f[1]), line));
            }
            for (Ranked r : top) {
                context.write(NullWritable.get(), new Text(r.line));
            }
        }
    }

    // =====================================================================================
    // Q3 Hourly errors: per (log_date, log_hour) -> errors (status 400-599), total,
    // error_rate = errors / total, COUNT(DISTINCT host) over error requests.
    // Composite key "date<TAB>HH<TAB>host" + secondary sort (FieldPrefix.Two*).
    // =====================================================================================

    public static class HourlyHostMapper extends Mapper<NullWritable, LogRecord, Text, LongPair> {
        private final Text key = new Text();
        private final LongPair value = new LongPair();

        @Override
        protected void map(NullWritable k, LogRecord r, Context context) throws IOException, InterruptedException {
            boolean error = r.statusCode >= 400 && r.statusCode <= 599;
            key.set(r.logDate + "\t" + String.format(Locale.ROOT, "%02d", r.logHour) + "\t" + r.host);
            context.write(key, value.set(1, error ? 1 : 0));
        }
    }

    public static class HourlyErrorReducer extends Reducer<Text, LongPair, Text, Text> {
        private final Text group = new Text();
        private final Text out = new Text();

        @Override
        protected void reduce(Text key, Iterable<LongPair> values, Context context) throws IOException, InterruptedException {
            String first = key.toString();
            int cut = first.indexOf('\t', first.indexOf('\t') + 1);
            group.set(first.substring(0, cut));
            long total = 0;
            long errors = 0;
            long distinctErrorHosts = 0;
            String previousHost = null;
            boolean previousHostHadError = false;
            for (LongPair v : values) {          // hosts arrive sorted within (date, hour)
                String host = suffixAfterTabs(key.toString(), 2);
                if (!host.equals(previousHost)) {
                    if (previousHostHadError) {
                        distinctErrorHosts++;
                    }
                    previousHost = host;
                    previousHostHadError = false;
                }
                total += v.a;
                errors += v.b;
                if (v.b > 0) {
                    previousHostHadError = true;
                }
            }
            if (previousHostHadError) {
                distinctErrorHosts++;
            }
            double errorRate = (double) errors / (double) total;
            out.set(errors + "\t" + total + "\t" + errorRate + "\t" + distinctErrorHosts);
            context.write(group, out);
        }
    }
}
