import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class MeanMaxMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
    public static final int MISSING = 9999;

    public void map(LongWritable key, Text value, Mapper<LongWritable, Text, Text,
    IntWritable>.Context context) throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }

        // README sample format: "YYYY-MM-DD TEMP QUALITY"
        String[] parts = line.split("\\s+");
        if (parts.length >= 3 && parts[0].matches("\\d{4}-\\d{2}-\\d{2}")) {
            try {
                String month = parts[0].substring(5, 7);
                int temperature = Integer.parseInt(parts[1]);
                String quality = parts[2];
                if (temperature != MISSING && quality.matches("[01459]")) {
                    context.write(new Text(month), new IntWritable(temperature));
                }
            } catch (RuntimeException ignored) {
                // Fall through to NCDC parser.
            }
            return;
        }

        // NCDC fixed-width format.
        if (line.length() < 93) {
            return;
        }

        try {
            String month = line.substring(19, 21);
            int temperature;

            if (line.charAt(87) == '+') {
                temperature = Integer.parseInt(line.substring(88, 92));
            } else {
                temperature = Integer.parseInt(line.substring(87, 92));
            }

            String quality = line.substring(92, 93);
            if (temperature != MISSING && quality.matches("[01459]")) {
                context.write(new Text(month), new IntWritable(temperature));
            }
        } catch (RuntimeException ignored) {
            // Skip malformed records.
        }
    }
}
