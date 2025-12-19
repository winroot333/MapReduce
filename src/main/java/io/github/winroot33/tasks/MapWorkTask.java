package io.github.winroot33.tasks;

import io.github.winroot33.Coordinator;
import lombok.RequiredArgsConstructor;

import java.io.FileNotFoundException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Внутренняя обработка Map задачи. Принимает пользовательскую функцию Map/
 */
@RequiredArgsConstructor
public class MapWorkTask implements Runnable {
    private final int taskId;
    private final String fileName;
    private final int reduceBucketCount;
    private final MapTask mapFunction;
    private final Coordinator coordinator;

    /**
     * Запуск задачи
     */
    @Override
    public void run() {
        try {
            String content = Files.readString(Paths.get(fileName));

            List<KeyValue> keyValues = mapFunction.map(content);

            var buckets = initializeBuckets();

            fillBuckets(keyValues, buckets);

            var outputFiles = writeTempResultFiles(buckets);

            coordinator.completeMapTask(taskId, outputFiles);

        } catch (Exception e) {
            System.err.println("Error completing Map task: " + e.getMessage());
        }
    }

    private Map<Integer, List<KeyValue>> initializeBuckets() {
        Map<Integer, List<KeyValue>> buckets = new HashMap<>();
        for (int i = 0; i < reduceBucketCount; i++) {
            buckets.put(i, new ArrayList<>());
        }
        return buckets;
    }

    private void fillBuckets(List<KeyValue> keyValues, Map<Integer, List<KeyValue>> buckets) {
        for (KeyValue kv : keyValues) {
            int bucketId = Math.abs(kv.key().hashCode()) % reduceBucketCount;
            buckets.get(bucketId).add(kv);
        }
    }

    private List<String> writeTempResultFiles(Map<Integer, List<KeyValue>> buckets) throws FileNotFoundException {
        List<String> outputFiles = new ArrayList<>();
        for (Map.Entry<Integer, List<KeyValue>> entry : buckets.entrySet()) {
            String intermediateFile = String.format("%smr-%d-%d.tmp",
                    coordinator.getTempFilesDir(), taskId, entry.getKey());

            try (PrintWriter writer = new PrintWriter(intermediateFile)) {
                for (KeyValue kv : entry.getValue()) {
                    writer.println(kv.toString());
                }
            }
            outputFiles.add(intermediateFile);
        }
        return outputFiles;
    }
}