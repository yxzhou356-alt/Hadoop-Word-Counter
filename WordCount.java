import java.io.IOException;
import java.util.StringTokenizer;
import java.util.Map;
import java.util.HashMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class WordCount {
   public static class TokenizerMapper extends Mapper<Object, Text, Text, Text>
   {
      private Text word = new Text();
      private Text docID = new Text();

      public void map(Object key, Text value, Context context) throws IOException, InterruptedException 
      {
         String line = value.toString();
         String[] parts = line.split("\t", 2);

         String currentDocId = parts[0];
         String text = parts[1];
         docID.set(currentDocId);

         StringTokenizer itr = new StringTokenizer(text);
         while (itr.hasMoreTokens()) 
         {
            word.set(itr.nextToken());
            context.write(word, docID);
         }
      }
   }

   public static class WordCountCombiner extends Reducer<Text, Text, Text, Text> {
      private Text result = new Text();

      public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
         Map<String, Integer> docIdCounts = new HashMap<>();
         for (Text val : values) {
            String docId = val.toString();
            docIdCounts.put(docId, docIdCounts.getOrDefault(docId, 0) + 1);
         }

         for (Map.Entry<String, Integer> entry : docIdCounts.entrySet()) {
            String outputValue = entry.getKey() + ":" + entry.getValue();
            result.set(outputValue);
            // Combiner (word, docID:count)
            context.write(key, result);
         }
      }
   }

   public static class WordCountReducer extends Reducer<Text, Text, Text, Text> {
      private Text result = new Text();

      public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
         Map<String, Integer> finalDocIdCounts = new HashMap<>();

         for (Text val : values) {
            // val = "docID:count"
            String line = val.toString();
            String[] parts = line.split(":", 2); // At most 2 parts

            if (parts.length == 2) {
               String docId = parts[0];
               int partialCount = Integer.parseInt(parts[1]); // Parse the count as an integer
               // Accumulate the counts for each docID
               finalDocIdCounts.put(docId, finalDocIdCounts.getOrDefault(docId, 0) + partialCount);
            }
         }

         StringBuilder outputString = new StringBuilder();
         boolean first = true;
         for (Map.Entry<String, Integer> entry : finalDocIdCounts.entrySet()) {
            if (!first) {
               outputString.append(",");
            }
            outputString.append(entry.getKey());
            outputString.append(":");
            outputString.append(entry.getValue());
            first = false;
         }

         result.set(outputString.toString());
         context.write(key, result);
      }
   }

   public static void main(String[] args) throws Exception 
   {
      Configuration conf = new Configuration();
      Job job = Job.getInstance(conf, "word count with docID");

      job.setJarByClass(WordCount.class);
      job.setMapperClass(TokenizerMapper.class);
      job.setCombinerClass(WordCountCombiner.class);
      job.setReducerClass(WordCountReducer.class);

      job.setOutputKeyClass(Text.class);
      job.setOutputValueClass(Text.class);

      FileInputFormat.addInputPath(job, new Path(args[1]));
      FileOutputFormat.setOutputPath(job, new Path(args[2]));

      System.exit(job.waitForCompletion(true) ? 0 : 1);
   }
}

// javac -cp $(hadoop classpath) WordCount.java
// jar cfe WordCount.jar WordCount *.class
// hadoop jar WordCount.jar in/norm_data/fulldata /home/runner/workspace/Output