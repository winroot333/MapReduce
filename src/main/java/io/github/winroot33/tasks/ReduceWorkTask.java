package io.github.winroot33.tasks;

import io.github.winroot33.Coordinator;
import lombok.RequiredArgsConstructor;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Внутренняя обработка Reduce задачи. Принимает пользовательскую функцию ReduceTask.
 */
@RequiredArgsConstructor
public class ReduceWorkTask implements Runnable {
    public static final String SEPARATOR = " ";
    public static final String RESULT_FILENAME_TEMPLATE = "%smr-out-%d.tmp";

    private final int taskId;
    private final List<String> intermediateFiles;
    private final ReduceTask reduceFunction;
    private final Coordinator coordinator;

    /**
     * Запуск задачи
     */
    @Override
    public void run() {
        try {
            List<KeyValue> allKeyValues = readTempResultFiles();

            Map<String, List<String>> grouped = groupValues(allKeyValues);

            List<String> results = applyReduce(grouped);

            String resultFile = writeResults(results);

            coordinator.completeReduceTask(taskId, resultFile);

        } catch (Exception e) {
            System.err.println("Reduce error: " + e.getMessage());
        }
    }

    private List<KeyValue> readTempResultFiles() throws IOException {
        List<KeyValue> allKeyValues = new ArrayList<>();
        for (String file : intermediateFiles) {
            var path = Paths.get(file);
            if (Files.exists(path)) {
                List<String> lines = Files.readAllLines(path);
                for (String line : lines) {
                    String[] parts = line.split(SEPARATOR, 2);
                    if (parts.length == 2) {
                        allKeyValues.add(new KeyValue(parts[0], parts[1]));
                    }
                }
            }
        }
        return allKeyValues;
    }

    private Map<String, List<String>> groupValues(List<KeyValue> allKeyValues) {

        Map<String, List<String>> grouped = new LinkedHashMap<>();
        for (KeyValue kv : allKeyValues) {
            grouped.computeIfAbsent(kv.key(), k -> new ArrayList<>())
                    .add(kv.value());
        }
        return grouped;
    }

    private List<String> applyReduce(Map<String, List<String>> groupedValues) {
        List<String> results = new ArrayList<>();

        for (Map.Entry<String, List<String>> entry : groupedValues.entrySet()) {
            String reducedValue = reduceFunction.reduce(entry.getKey(), entry.getValue());
            results.add(entry.getKey() + SEPARATOR + reducedValue);
        }

        return results;
    }

    private String writeResults(List<String> results) throws IOException {
        String resultFile = RESULT_FILENAME_TEMPLATE.formatted(
                coordinator.getTempFilesDir(), taskId);

        Files.write(Paths.get(resultFile), results, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING);

        return resultFile;
    }
}


