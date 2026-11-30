package nasa.mr;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;

/**
 * Applies the shared parsing specification (spec/patterns.txt) to one raw line.
 *
 * The pattern text is NOT retyped here: the driver reads it from the shared spec file and
 * passes it through the job configuration. Two Java-specific details keep the semantics
 * identical to the Python reference (re.ASCII):
 *   - UNIX_LINES: only '\n' is a line terminator, so '.' and '$' treat '\r' and the Latin-1
 *     NEL character (U+0085) like any other character, as Python does;
 *   - Java's \s, \S and \d are ASCII-only by default, as the specification requires.
 */
public final class LogParser {
    public static final String CONF_LOG_RE = "nasa.spec.log_re";
    public static final String CONF_REQUEST_RE = "nasa.spec.request_re";
    public static final String CONF_MONTHS = "nasa.spec.months";

    private static final Pattern DIGITS = Pattern.compile("[0-9]+");

    private final Pattern record;
    private final Pattern request;
    private final Map<String, String> monthNumber = new HashMap<>();

    public LogParser(String logRe, String requestRe, String[] months) {
        record = Pattern.compile(logRe, Pattern.UNIX_LINES);
        request = Pattern.compile(requestRe, Pattern.UNIX_LINES);
        for (int i = 0; i < months.length; i++) {
            monthNumber.put(months[i], String.format(Locale.ROOT, "%02d", i + 1));
        }
    }

    public static LogParser fromConf(Configuration conf) {
        String logRe = conf.get(CONF_LOG_RE);
        String requestRe = conf.get(CONF_REQUEST_RE);
        String months = conf.get(CONF_MONTHS);
        if (logRe == null || requestRe == null || months == null) {
            throw new IllegalStateException("parsing specification missing from job configuration");
        }
        return new LogParser(logRe, requestRe, months.split(","));
    }

    /** Fills rec and returns true for a valid record; returns false for a malformed line. */
    public boolean parse(String line, LogRecord rec) {
        Matcher m = record.matcher(line);
        if (!m.find()) {
            return false;
        }
        String month = monthNumber.get(m.group(3));
        if (month == null) {                       // month must be exactly Jan..Dec
            return false;
        }
        rec.host = m.group(1);
        rec.logDate = m.group(4) + "-" + month + "-" + m.group(2);
        rec.timestamp = rec.logDate + " " + m.group(5) + ":" + m.group(6) + ":" + m.group(7);
        rec.logHour = Integer.parseInt(m.group(5));

        Matcher r = request.matcher(m.group(9));   // lenient split: missing tokens -> NULL
        boolean ok = r.find();
        rec.httpMethod = ok ? emptyToNull(r.group(1)) : null;
        rec.resourcePath = ok ? emptyToNull(r.group(2)) : null;
        rec.protocolVersion = ok ? emptyToNull(r.group(3)) : null;

        rec.statusCode = Integer.parseInt(m.group(10));
        String bytes = m.groupCount() >= 11 ? m.group(11) : null;   // missing / '-' / non-numeric -> 0
        rec.bytesTransferred = (bytes != null && DIGITS.matcher(bytes).matches()) ? Long.parseLong(bytes) : 0L;
        return true;
    }

    private static String emptyToNull(String s) {
        return (s == null || s.isEmpty()) ? null : s;
    }
}
