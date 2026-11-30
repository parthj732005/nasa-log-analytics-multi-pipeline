package nasa.mr;

import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/** Per-batch statistics: "batch_id<TAB>record_count<TAB>malformed_count", ordered by batch_id. */
public class BatchStatsReducer extends Reducer<IntWritable, LongPair, IntWritable, Text> {
    private final Text out = new Text();

    @Override
    protected void reduce(IntWritable batch, Iterable<LongPair> values, Context context)
            throws IOException, InterruptedException {
        long records = 0;
        long malformed = 0;
        for (LongPair v : values) {
            records += v.a;
            malformed += v.b;
        }
        out.set(records + "\t" + malformed);
        context.write(batch, out);
    }
}
