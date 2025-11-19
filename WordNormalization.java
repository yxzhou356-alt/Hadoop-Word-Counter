import java.io.File;
import java.io.BufferedReader;
import java.io.FileReader;
import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.lang.System;
import java.nio.file.Files;
import java.nio.file.Paths;

public class WordNormalization {
   public static void main(String[] args) {
       String path = "in/data-2/fulldata";
       String outputPath = "in/norm_data/fulldata";

       try {
            Files.createDirectories(Paths.get(outputPath));
        } catch (IOException e) {
            e.printStackTrace();
            return;
        }
       
     File fileFolder = new File(path);
     File[] files = fileFolder.listFiles();
     if (files != null && files.length > 0) {
        for (File file : files) {
          // TODO: remove all the punctuation marks
          // TODO: normalize the input string
          // TODO: convert the input string to lower case
            if (file.isFile()) {
                StringBuilder contentBuilder = new StringBuilder();
                String docID = "";
          
          try (BufferedReader reader = new BufferedReader(new FileReader(file))) {
            String firstLine = reader.readLine();
            if (firstLine == null) {
                // If firstLine is null, the file is empty
                System.err.println("File is empty, skipping: " + file.getName());
                continue;
            }

            String[] parts = firstLine.split("\t", 2);
            docID = parts[0];
            // Add to StringBuilder
            contentBuilder.append(parts[1]);

            // Read the remaining lines
            String remainingLine;
            while ((remainingLine = reader.readLine()) != null) {
                // Append a space before appending the next line
                contentBuilder.append(" ");
                contentBuilder.append(remainingLine);
            }
            
            // Convert StringBuilder to String
            String fullText = contentBuilder.toString();

            // Normalize the text
            String lowerCaseText = fullText.toLowerCase();
            String noPunctuationText = lowerCaseText.replaceAll("[\\p{Punct}\\d]", " ");
            String normalizedText = noPunctuationText.replaceAll("\\s+", " ").trim();

            // Write to output file
            File outputFile = new File(outputPath, file.getName());
            try (BufferedWriter writer = new BufferedWriter(new FileWriter(outputFile))) {
                writer.write(docID + "\t" + normalizedText);
            } catch (IOException e) {
                System.err.println("Error writing to file: " + outputFile.getName());
                e.printStackTrace();
            }
          } catch (Exception e){
              System.err.println("An error occurred while processing file: " + file.getName());
              e.printStackTrace(); 
          }
            }
        }
     }
   }
}