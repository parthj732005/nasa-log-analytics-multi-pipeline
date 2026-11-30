package nasa.mr;

import java.io.IOException;
import java.util.Arrays;

import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

/**
 * Stage "load" (map-only job). Reads one whole raw input file (see OrderedTextInputFormat)
 * and tags every line, malformed or not, with (file sequence, line number) at ingestion,
 * before any parsing. The raw bytes are kept unchanged.
 *
 * The file sequence comes from the staged file name "NN_original-name" that the Python
 * runner gives each input in the logical order (00 = Jul95, 01 = Aug95). The per-file line
 * count is published as the counter NASA_LINES/file_NN; the driver turns those counts into
 * the offsets that make the global ordinal n.
 */
public class IngestMapper extends Mapper<LongWritable, Text, LineKey, BytesWritable> {
    public static final String COUNTER_GROUP = "NASA_LINES";

    private final LineKey key = new LineKey();
    private final BytesWritable raw = new BytesWritable();
    private int fileSeq;
    private long lineNo;
    private Counter lines;

    @Override
    protected void setup(Context context) {
        String name = ((FileSplit) context.getInputSplit()).getPath().getName();
        int cut = name.indexOf('_');
        if (cut <= 0) {
            throw new IllegalArgumentException("staged input must be named NN_<file>: " + name);
        }
        fileSeq = Integer.parseInt(name.substring(0, cut));
        lineNo = 0;
        lines = context.getCounter(COUNTER_GROUP, "file_" + fileSeq);
    }

    @Override
    protected void map(LongWritable offset, Text line, Context context) throws IOException, InterruptedException {
        lineNo++;
        byte[] bytes = Arrays.copyOf(line.getBytes(), line.getLength());   // raw bytes, not decoded
        raw.set(bytes, 0, bytes.length);
        context.write(key.set(fileSeq, lineNo), raw);
        lines.increment(1);
    }
}
