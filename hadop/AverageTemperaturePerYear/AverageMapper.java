import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class AverageMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
    public static final int MISSING = 9999;

    public void map(LongWritable key, Text value, Mapper<LongWritable, Text, Text,
    IntWritable>.Context context) throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }

        // README sample format: "YYYY TEMP QUALITY"
        String[] parts = line.split("\\s+");
        if (parts.length >= 3 && parts[0].matches("\\d{4}")) {
            try {
                int temperature = Integer.parseInt(parts[1]);
                String quality = parts[2];
                if (temperature != MISSING && quality.matches("[01459]")) {
                    context.write(new Text(parts[0]), new IntWritable(temperature));
                }
            } catch (NumberFormatException ignored) {
                // Fall through to NCDC parser.
            }
            return;
        }

        // NCDC fixed-width format.
        if (line.length() < 93) {
            return;
        }

        try {
            String year = line.substring(15, 19);
            int temperature;

            if (line.charAt(87) == '+') {
                temperature = Integer.parseInt(line.substring(88, 92));
            } else {
                temperature = Integer.parseInt(line.substring(87, 92));
            }

            String quality = line.substring(92, 93);
            if (temperature != MISSING && quality.matches("[01459]")) {
                context.write(new Text(year), new IntWritable(temperature));
            }
        } catch (RuntimeException ignored) {
            // Skip malformed records.
        }
    }
}
