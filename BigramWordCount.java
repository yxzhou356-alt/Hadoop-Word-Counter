import java.io.IOException;
import java.util.StringTokenizer;
import java.util.Map;
import java.util.HashMap;
import java.util.Set;
import java.util.HashSet;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class BigramWordCount {
   public static class BigramMapper extends Mapper<Object, Text, Text, Text>
   {
      private Text bigram = new Text();
      private Text docID = new Text();
      
      private static final Set<String> targetBigrams = new HashSet<>();
      protected void setup(Context context) throws IOException, InterruptedException {
            System.out.println("--- HELLO, I AM THE BIGRAM MAPPER! THE NEW CODE IS RUNNING! ---");
              targetBigrams.add("computer science");
              targetBigrams.add("information retrieval");
              targetBigrams.add("power politics");
              targetBigrams.add("los angeles");
              targetBigrams.add("bruce willis");
          }

      public void map(Object key, Text value, Context context) throws IOException, InterruptedException 
      {
         String line = value.toString();
         String[] parts = line.split("\t", 2);

         String currentDocId = parts[0];
         String text = parts[1];
         docID.set(currentDocId);

         String[] words = text.split(" ");
         for (int i = 0; i < words.length - 1; i++) {
            if (words[i].isEmpty() || words[i+1].isEmpty()) {
                continue;
            }

            String bigramKey = words[i] + " " + words[i+1];

            if (targetBigrams.contains(bigramKey)) {
               System.err.println("EMIT: " + bigramKey + " -> " + currentDocId);
                bigram.set(bigramKey);
                context.write(bigram, docID);
            }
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

            // if (parts.length == 2) {
               String docId = parts[0];
               int partialCount = Integer.parseInt(parts[1]); // Parse the count as an integer
               // Accumulate the counts for each docID
               finalDocIdCounts.put(docId, finalDocIdCounts.getOrDefault(docId, 0) + partialCount);
            // }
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

      job.setJarByClass(BigramWordCount.class);
      job.setMapperClass(BigramMapper.class);
      job.setCombinerClass(WordCountCombiner.class);
      job.setReducerClass(WordCountReducer.class);

      job.setOutputKeyClass(Text.class);
      job.setOutputValueClass(Text.class);

      FileInputFormat.addInputPath(job, new Path(args[0]));
      FileOutputFormat.setOutputPath(job, new Path(args[1]));

      System.exit(job.waitForCompletion(true) ? 0 : 1);
   }
}// WordCount

// javac -cp $(hadoop classpath) BigramWordCount.java
// jar cfe BigramWordCount.jar BigramWordCount *.class
// hadoop jar BigramWordCount.jar BigramWordCount in/norm_data/devdata /home/runner/workspace/bigramOutput

// hadoop jar BigramWordCount.jar in/norm_data/devdata /home/runner/workspace/bigramOutput