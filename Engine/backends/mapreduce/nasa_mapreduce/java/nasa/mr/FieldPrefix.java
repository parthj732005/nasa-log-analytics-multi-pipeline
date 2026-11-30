package nasa.mr;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.io.WritableUtils;
import org.apache.hadoop.mapreduce.Partitioner;

/**
 * Secondary-sort helpers for composite Text keys "f1<TAB>f2<TAB>...".
 *
 * Q2 uses keys "path<TAB>host" and Q3 uses "date<TAB>hour<TAB>host". The full key is the
 * sort key (Text byte order), but partitioning and reducer grouping use only the leading
 * field(s), so one reduce() call sees ALL hosts of a group, sorted, and counts distinct
 * hosts by watching the host change - no in-memory host set is needed. Tabs cannot occur
 * inside the fields (host and path come from \S tokens; date and hour are digits), so the
 * leading fields are unambiguous and all keys of one group are contiguous in sort order.
 */
public final class FieldPrefix {
    private FieldPrefix() {
    }

    /** Length in bytes of the first `fields` tab-separated fields (excluding the next tab). */
    static int prefixLength(byte[] b, int start, int len, int fields) {
        int seen = 0;
        for (int i = start; i < start + len; i++) {
            if (b[i] == '\t' && ++seen == fields) {
                return i - start;
            }
        }
        return len;
    }

    static int prefixHash(Text key, int fields) {
        int len = prefixLength(key.getBytes(), 0, key.getLength(), fields);
        return WritableComparator.hashBytes(key.getBytes(), len) & Integer.MAX_VALUE;
    }

    /** Compares two serialized Text keys on their first `fields` fields only (raw bytes). */
    static int comparePrefix(byte[] b1, int s1, byte[] b2, int s2, int fields) {
        int n1 = WritableUtils.decodeVIntSize(b1[s1]);
        int n2 = WritableUtils.decodeVIntSize(b2[s2]);
        int l1 = readVInt(b1, s1);
        int l2 = readVInt(b2, s2);
        int p1 = prefixLength(b1, s1 + n1, l1, fields);
        int p2 = prefixLength(b2, s2 + n2, l2, fields);
        return WritableComparator.compareBytes(b1, s1 + n1, p1, b2, s2 + n2, p2);
    }

    private static int readVInt(byte[] b, int s) {
        try {
            return WritableComparator.readVInt(b, s);
        } catch (java.io.IOException e) {
            throw new IllegalArgumentException(e);
        }
    }

    // ---- one leading field (Q2: path) ----

    public static class OnePartitioner<V> extends Partitioner<Text, V> {
        @Override
        public int getPartition(Text key, V value, int numPartitions) {
            return prefixHash(key, 1) % numPartitions;
        }
    }

    public static class OneGrouping extends WritableComparator {
        public OneGrouping() {
            super(Text.class);
        }

        @Override
        public int compare(byte[] b1, int s1, int l1, byte[] b2, int s2, int l2) {
            return comparePrefix(b1, s1, b2, s2, 1);
        }
    }

    // ---- two leading fields (Q3: date, hour) ----

    public static class TwoPartitioner<V> extends Partitioner<Text, V> {
        @Override
        public int getPartition(Text key, V value, int numPartitions) {
            return prefixHash(key, 2) % numPartitions;
        }
    }

    public static class TwoGrouping extends WritableComparator {
        public TwoGrouping() {
            super(Text.class);
        }

        @Override
        public int compare(byte[] b1, int s1, int l1, byte[] b2, int s2, int l2) {
            return comparePrefix(b1, s1, b2, s2, 2);
        }
    }
}
