package nasa.pig;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.util.LineReader;
import org.apache.pig.LoadFunc;
import org.apache.pig.backend.hadoop.executionengine.mapReduceLayer.PigSplit;
import org.apache.pig.data.Tuple;
import org.apache.pig.data.TupleFactory;

/** Reads one tuple per physical LF-delimited record, including empty records. */
public final class RawBatchLoader extends LoadFunc {
    private RecordReader<LongWritable, Text> reader;

    @Override
    public InputFormat<LongWritable, Text> getInputFormat() {
        return new BatchInputFormat();
    }

    @Override
    public void setLocation(String location, Job job) throws IOException {
        FileInputFormat.setInputPaths(job, location);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void prepareToRead(RecordReader reader, PigSplit split) {
        this.reader = reader;
    }

    @Override
    public Tuple getNext() throws IOException {
        try {
            if (!reader.nextKeyValue()) {
                return null;
            }
            Text raw = reader.getCurrentValue();
            int length = raw.getLength();
            byte[] bytes = raw.getBytes();
            while (length > 0 && bytes[length - 1] == '\r') {
                length--;
            }
            Tuple row = TupleFactory.getInstance().newTuple(2);
            row.set(0, reader.getCurrentKey().get());
            row.set(1, new String(bytes, 0, length, StandardCharsets.ISO_8859_1));
            return row;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while reading a staged Pig batch", e);
        }
    }

    public static final class BatchInputFormat extends FileInputFormat<LongWritable, Text> {
        @Override
        protected boolean isSplitable(JobContext context, Path path) {
            return false;
        }

        @Override
        public RecordReader<LongWritable, Text> createRecordReader(
                InputSplit split, TaskAttemptContext context) {
            return new BatchReader();
        }
    }

    private static final class BatchReader extends RecordReader<LongWritable, Text> {
        private final LongWritable batchId = new LongWritable();
        private final Text line = new Text();
        private LineReader source;
        private long consumed;
        private long length;

        @Override
        public void initialize(InputSplit split, TaskAttemptContext context) throws IOException {
            FileSplit file = (FileSplit) split;
            Path path = file.getPath();
            String name = path.getName();
            batchId.set(Long.parseLong(name.substring(0, name.indexOf('-'))));
            length = file.getLength();
            Configuration config = context.getConfiguration();
            source = new LineReader(path.getFileSystem(config).open(path), config, new byte[] {'\n'});
        }

        @Override
        public boolean nextKeyValue() throws IOException {
            int read = source.readLine(line);
            consumed += read;
            return read > 0;
        }

        @Override
        public LongWritable getCurrentKey() { return batchId; }

        @Override
        public Text getCurrentValue() { return line; }

        @Override
        public float getProgress() { return length == 0 ? 1 : (float) consumed / length; }

        @Override
        public void close() throws IOException {
            if (source != null) {
                source.close();
            }
        }
    }
}
