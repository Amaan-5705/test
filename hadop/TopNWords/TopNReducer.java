import java.io.IOException;
import java.util.*;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class TopNReducer extends Reducer<Text, IntWritable, Text, IntWritable> {

    private Map<Text, IntWritable> countMap = new HashMap<>();

    @Override
    protected void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {

        int sum = 0;
        for (IntWritable val : values) {
            sum += val.get();
        }

        countMap.put(new Text(key), new IntWritable(sum));
    }

    @Override
    protected void cleanup(Context context)
            throws IOException, InterruptedException {

        // Convert map to list
        List<Map.Entry<Text, IntWritable>> list =
                new ArrayList<>(countMap.entrySet());

        // Sort in descending order
        list.sort((a, b) -> b.getValue().compareTo(a.getValue()));

        // Get Top N from configuration (default = 10).
        int N = context.getConfiguration().getInt("top.n", 10);
        int count = 0;

        for (Map.Entry<Text, IntWritable> entry : list) {
            if (count == N) break;

            context.write(entry.getKey(), entry.getValue());
            count++;
        }
    }
}
