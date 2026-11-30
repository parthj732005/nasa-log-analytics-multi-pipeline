package nasa.mr;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;

/**
 * TextInputFormat that never splits a file, so ONE mapper reads each input file from its
 * first to its last line, in order. That is what lets the ingest mapper number the lines.
 * (Gzip is not splittable anyway; this also covers plain-text inputs such as the fixture.)
 *
 * The driver sets textinputformat.record.delimiter to "\n", so only LF ends a line, exactly
 * like the Python reference; a trailing CR is removed later together with the reference's
 * rstrip("\r\n").
 */
public class OrderedTextInputFormat extends TextInputFormat {
    @Override
    protected boolean isSplitable(JobContext context, Path file) {
        return false;
    }
}
