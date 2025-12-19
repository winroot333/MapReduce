package io.github.winroot33;

import io.github.winroot33.tasks.KeyValue;
import io.github.winroot33.tasks.MapTask;
import io.github.winroot33.tasks.ReduceTask;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class Main {
    public static void main(String[] args) throws IOException, InterruptedException {

        var files = writeInputFiles();

        MapTask wordCountMap = (content) -> {
            return Arrays.stream(content.split("\\s+"))
                    .filter(word -> !word.isEmpty())
                    .map(word -> new KeyValue(word, "1"))
                    .toList();
        };

        ReduceTask wordCountReduce = (key, values) -> {
            return String.valueOf(
                    values.stream()
                            .mapToInt(Integer::parseInt)
                            .sum()
            );
        };

        MapReduce mapReduce = new MapReduce(
                3,
                files,
                "./files/result.txt",
                66,
                wordCountMap,
                wordCountReduce
        );

        System.out.println("Starting MapReduce...");
        mapReduce.start();
        mapReduce.waitForCompletion();
        System.out.println("MapReduce completed!");

        String result = Files.readString(Paths.get("files", "result.txt"));
        System.out.println("\nResult:");
        System.out.println(result);

        deleteInputFiles(files);
    }

    private static void deleteInputFiles(List<String> files) {
        files.forEach((file) -> {
            try {
                Files.deleteIfExists(Paths.get(file));
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
    }

    private static List<String> writeInputFiles() throws IOException {
        List<String> contents = Arrays.asList(
                "test test test hello world hello map reduce",
                "java reduce  map 123",
                "reduce map java hello test ТЕСТ ТЕСТ ТЕСТ"
        );

        List<String> files = new ArrayList<>();
        for (int i = 0; i < contents.size(); i++) {
            var fileName = "./files/input" + (i + 1) + ".txt";
            Path path = Paths.get(fileName);
            path.getParent().toFile().mkdirs();
            files.add(fileName);
            Files.writeString(path, contents.get(i));

        }
        return files;
    }

}
