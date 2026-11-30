package nasa.mr;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;

/**
 * Stage "parse". For every ingested raw line:
 *   n        = offset(file) + line number          (global ordinal, malformed lines included)
 *   batch_id = (n - 1) / B + 1                      (= ceil(n / B))
 * then decode ISO-8859-1, strip trailing CR/LF, and apply the shared pattern.
 *
 * Side outputs (MultipleOutputs): valid records -> parsed/ (SequenceFile of LogRecord, read
 * by the three query jobs); malformed lines -> malformed/ (text "n<TAB>raw line", kept for
 * inspection, never dropped silently). Main output: (batch_id, (1, malformed?1:0)), summed
 * by the combiner and BatchStatsReducer into the per-batch statistics.
 */
public class ParseMapper extends Mapper<LineKey, BytesWritable, IntWritable, LongPair> {
    public static final String CONF_OFFSETS = "nasa.file.offsets";
    public static final String CONF_BATCH_SIZE = "nasa.batch.size";
    public static final String PARSED = "parsed";
    public static final String MALFORMED = "malformed";

    private long[] offsets;
    private long batchSize;
    private LogParser parser;
    private MultipleOutputs<IntWritable, LongPair> mos;
    private Counter malformedCounter;

    private final LogRecord rec = new LogRecord();
    private final IntWritable batch = new IntWritable();
    private final LongPair count = new LongPair();
    private final LongWritable ordinal = new LongWritable();
    private final Text rawText = new Text();

    @Override
    protected void setup(Context context) {
        Configuration conf = context.getConfiguration();
        String[] parts = conf.get(CONF_OFFSETS).split(",");
        offsets = new long[parts.length];
        for (int i = 0; i < parts.length; i++) {
            offsets[i] = Long.parseLong(parts[i].trim());
        }
        batchSize = conf.getLong(CONF_BATCH_SIZE, -1);
        if (batchSize < 1) {
            throw new IllegalArgumentException(CONF_BATCH_SIZE + " must be >= 1");
        }
        parser = LogParser.fromConf(conf);
        mos = new MultipleOutputs<>(context);
        malformedCounter = context.getCounter("NASA_PARSE", "MALFORMED");
    }

    @Override
    protected void map(LineKey key, BytesWritable value, Context context) throws IOException, InterruptedException {
        long n = offsets[key.fileSeq] + key.lineNo;
        int batchId = (int) ((n - 1) / batchSize + 1);

        byte[] b = value.getBytes();
        int len = value.getLength();
        while (len > 0 && (b[len - 1] == '\r' || b[len - 1] == '\n')) {   // = Python rstrip("\r\n")
            len--;
        }
        String line = new String(b, 0, len, StandardCharsets.ISO_8859_1);

        boolean valid = parser.parse(line, rec);
        if (valid) {
            rec.n = n;
            rec.batchId = batchId;
            mos.write(PARSED, NullWritable.get(), rec, PARSED + "/part");
        } else {
            malformedCounter.increment(1);
            ordinal.set(n);
            rawText.set(line);
            mos.write(MALFORMED, ordinal, rawText, MALFORMED + "/part");
        }
        batch.set(batchId);
        context.write(batch, count.set(1, valid ? 0 : 1));
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        mos.close();
    }
}
