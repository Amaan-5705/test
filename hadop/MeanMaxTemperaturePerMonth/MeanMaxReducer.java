import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class MeanMaxReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
    public void reduce(Text key, Iterable<IntWritable> values, Reducer<Text, IntWritable,
    Text, IntWritable>.Context context) throws IOException, InterruptedException {
        int total_temp = 0;
        int count = 0;

        for (IntWritable value : values) {
            total_temp += value.get();
            count++;
        }

        if (count > 0) {
            context.write(key, new IntWritable(total_temp / count));
        }
    }
}
