package nasa.mr;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableUtils;

/**
 * Position of a raw line at ingestion: input file sequence number (0 = first file in the
 * logical order, i.e. Jul95) and 1-based line number inside that file. Together with the
 * per-file line counts this gives the global ordinal n used for batching.
 */
public class LineKey implements WritableComparable<LineKey> {
    public int fileSeq;
    public long lineNo;

    public LineKey() {
    }

    public LineKey set(int fileSeq, long lineNo) {
        this.fileSeq = fileSeq;
        this.lineNo = lineNo;
        return this;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        WritableUtils.writeVInt(out, fileSeq);
        WritableUtils.writeVLong(out, lineNo);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        fileSeq = WritableUtils.readVInt(in);
        lineNo = WritableUtils.readVLong(in);
    }

    @Override
    public int compareTo(LineKey o) {
        int c = Integer.compare(fileSeq, o.fileSeq);
        return c != 0 ? c : Long.compare(lineNo, o.lineNo);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof LineKey && compareTo((LineKey) o) == 0;
    }

    @Override
    public int hashCode() {
        return 31 * fileSeq + Long.hashCode(lineNo);
    }

    @Override
    public String toString() {
        return fileSeq + ":" + lineNo;
    }
}
