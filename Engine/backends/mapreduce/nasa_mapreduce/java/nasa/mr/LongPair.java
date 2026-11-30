package nasa.mr;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;
import org.apache.hadoop.io.WritableUtils;

/** Two summable longs, e.g. (request count, bytes) or (records, malformed). */
public class LongPair implements Writable {
    public long a;
    public long b;

    public LongPair() {
    }

    public LongPair set(long a, long b) {
        this.a = a;
        this.b = b;
        return this;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        WritableUtils.writeVLong(out, a);
        WritableUtils.writeVLong(out, b);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        a = WritableUtils.readVLong(in);
        b = WritableUtils.readVLong(in);
    }

    @Override
    public String toString() {
        return a + "\t" + b;
    }
}
