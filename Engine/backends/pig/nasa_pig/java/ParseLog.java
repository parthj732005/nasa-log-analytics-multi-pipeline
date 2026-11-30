package nasa.pig;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.pig.EvalFunc;
import org.apache.pig.data.Tuple;
import org.apache.pig.data.TupleFactory;

/** Pig UDF applying the team's shared patterns to one raw record. */
public final class ParseLog extends EvalFunc<Tuple> {
    private static final Pattern DIGITS = Pattern.compile("[0-9]+");
    private final Pattern log;
    private final Pattern request;
    private final List<String> months;

    public ParseLog(String logPattern, String requestPattern, String monthNames) {
        log = pattern(logPattern);
        request = pattern(requestPattern);
        months = List.of(monthNames.split(","));
    }

    @Override
    public Tuple exec(Tuple input) throws IOException {
        Matcher row = log.matcher((String) input.get(0));
        Tuple parsed = TupleFactory.getInstance().newTuple(9);
        if (!row.matches()) {
            return parsed;
        }
        int month = months.indexOf(row.group(3)) + 1;
        if (month == 0) {
            return parsed;
        }

        Matcher tokens = request.matcher(row.group(9));
        tokens.lookingAt();
        String monthText = month < 10 ? "0" + month : Integer.toString(month);
        String date = row.group(4) + "-" + monthText + "-" + row.group(2);
        String timestamp = date + " " + row.group(5) + ":" + row.group(6) + ":" + row.group(7);
        String bytes = row.group(11);
        parsed.set(0, row.group(1));
        parsed.set(1, timestamp);
        parsed.set(2, date);
        parsed.set(3, Integer.valueOf(row.group(5)));
        parsed.set(4, token(tokens, 1));
        parsed.set(5, token(tokens, 2));
        parsed.set(6, token(tokens, 3));
        parsed.set(7, Integer.valueOf(row.group(10)));
        parsed.set(8, bytes == null || !DIGITS.matcher(bytes).matches() ? 0L : Long.parseLong(bytes));
        return parsed;
    }

    private static Pattern pattern(String encoded) {
        String regex = new String(Base64.getDecoder().decode(encoded), StandardCharsets.UTF_8);
        // LF is the record separator; Java otherwise treats several Latin-1 characters as line endings.
        return Pattern.compile(regex, Pattern.UNIX_LINES);
    }

    private static String token(Matcher request, int position) {
        String value = request.group(position);
        return value.isEmpty() ? null : value;
    }
}
