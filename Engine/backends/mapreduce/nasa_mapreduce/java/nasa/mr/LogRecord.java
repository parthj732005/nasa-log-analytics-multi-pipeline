package nasa.mr;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.io.WritableUtils;

/**
 * One parsed (valid) log record: the nine structured fields of the specification plus the
 * global ordinal n and the batch id. Stored in HDFS as a SequenceFile value, so NULL request
 * tokens and arbitrary path characters survive without any text escaping.
 */
public class LogRecord implements Writable {
    public long n;
    public int batchId;
    public String host;
    public String timestamp;      // YYYY-MM-DD HH:MM:SS (local time as printed in the log)
    public String logDate;        // YYYY-MM-DD
    public int logHour;           // 0..23
    public String httpMethod;     // null if missing
    public String resourcePath;   // null if missing
    public String protocolVersion; // null if missing
    public int statusCode;
    public long bytesTransferred; // '-' or non-numeric -> 0

    @Override
    public void write(DataOutput out) throws IOException {
        WritableUtils.writeVLong(out, n);
        WritableUtils.writeVInt(out, batchId);
        Text.writeString(out, host);
        Text.writeString(out, timestamp);
        Text.writeString(out, logDate);
        WritableUtils.writeVInt(out, logHour);
        writeNullable(out, httpMethod);
        writeNullable(out, resourcePath);
        writeNullable(out, protocolVersion);
        WritableUtils.writeVInt(out, statusCode);
        WritableUtils.writeVLong(out, bytesTransferred);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        n = WritableUtils.readVLong(in);
        batchId = WritableUtils.readVInt(in);
        host = Text.readString(in);
        timestamp = Text.readString(in);
        logDate = Text.readString(in);
        logHour = WritableUtils.readVInt(in);
        httpMethod = readNullable(in);
        resourcePath = readNullable(in);
        protocolVersion = readNullable(in);
        statusCode = WritableUtils.readVInt(in);
        bytesTransferred = WritableUtils.readVLong(in);
    }

    private static void writeNullable(DataOutput out, String s) throws IOException {
        out.writeBoolean(s != null);
        if (s != null) {
            Text.writeString(out, s);
        }
    }

    private static String readNullable(DataInput in) throws IOException {
        return in.readBoolean() ? Text.readString(in) : null;
    }

    @Override
    public String toString() {
        return n + "\t" + batchId + "\t" + host + "\t" + timestamp + "\t" + logDate + "\t" + logHour
                + "\t" + httpMethod + "\t" + resourcePath + "\t" + protocolVersion + "\t" + statusCode
                + "\t" + bytesTransferred;
    }
}
