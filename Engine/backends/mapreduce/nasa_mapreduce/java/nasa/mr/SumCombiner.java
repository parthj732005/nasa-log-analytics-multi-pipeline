package nasa.mr;

import java.io.IOException;

import org.apache.hadoop.mapreduce.Reducer;

/**
 * Combiner used by every job: adds the LongPair values of identical keys on the map side.
 * Sums are associative and commutative, so this only shrinks the shuffle; the results do not
 * change (distinct counting is done later in the reducers, on the composite keys).
 */
public class SumCombiner<K> extends Reducer<K, LongPair, K, LongPair> {
    private final LongPair sum = new LongPair();

    @Override
    protected void reduce(K key, Iterable<LongPair> values, Context context) throws IOException, InterruptedException {
        long a = 0;
        long b = 0;
        for (LongPair v : values) {
            a += v.a;
            b += v.b;
        }
        context.write(key, sum.set(a, b));
    }
}
