package io.github.winroot33;

import io.github.winroot33.tasks.MapTask;
import io.github.winroot33.tasks.MapWorkTask;
import io.github.winroot33.tasks.ReduceTask;
import io.github.winroot33.tasks.ReduceWorkTask;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * Класс координатора для запущенных воркеров. Создает, выдает и принимает задачи.
 * Склеивает финальный файл с результатом из результатов Reduce задач.
 */
@RequiredArgsConstructor
public class Coordinator {
    public static final String REDUCE_FILENAME_TEMPLATE = "%smr-%d-%d.tmp";
    @Getter
    private final String tempFilesDir;
    private final List<String> inputFiles;
    private final String resultFile;
    private final int reduceBucketCount;

    private final MapTask mapFunction;
    private final ReduceTask reduceFunction;

    private final BlockingQueue<Runnable> taskQueue = new LinkedBlockingQueue<>();
    private final Map<Integer, List<String>> mapOutputs = new ConcurrentHashMap<>();
    private final List<String> reduceResults = Collections.synchronizedList(new ArrayList<>());

    private volatile boolean mapPhaseDone = false;
    private volatile boolean allDone = false;

    /**
     * Запуск создания зачад
     */
    public void start() {
        try {
            Files.createDirectories(Paths.get(tempFilesDir));
        } catch (IOException e) {
            throw new RuntimeException("Failed to create temp directory", e);
        }

        for (int i = 0; i < inputFiles.size(); i++) {
            taskQueue.offer(new MapWorkTask(i, inputFiles.get(i), reduceBucketCount,
                    mapFunction, this));
        }
    }

    /**
     * Callback для воркера, для сообщения что Map задача выполнена.
     *
     * @param taskId      id задачи
     * @param outputFiles Список путей к файлам с результатами записанных воркером
     */
    public synchronized void completeMapTask(int taskId, List<String> outputFiles) {
        mapOutputs.put(taskId, outputFiles);

        if (mapOutputs.size() == inputFiles.size() && !mapPhaseDone) {
            mapPhaseDone = true;
            startReducePhase();
        }
    }

    /**
     * Начало Reduce фазы когда все Map задачи были выполнены воркерами
     */
    private void startReducePhase() {
        for (int reduceId = 0; reduceId < reduceBucketCount; reduceId++) {
            List<String> reduceFiles = new ArrayList<>();

            for (int mapId = 0; mapId < inputFiles.size(); mapId++) {
                String file = REDUCE_FILENAME_TEMPLATE.formatted(tempFilesDir, mapId, reduceId);
                reduceFiles.add(file);
            }

            taskQueue.add(new ReduceWorkTask(reduceId, reduceFiles, reduceFunction, this));
        }
    }

    /**
     * Callback для воркеров при выполнении Reduce задачи.
     *
     * @param taskId     id задачи
     * @param resultFile записанный воркером путь к файлу с результатом reduce задачи
     */
    public synchronized void completeReduceTask(int taskId, String resultFile) {
        reduceResults.add(resultFile);

        if (reduceResults.size() == reduceBucketCount && !allDone) {
            allDone = true;
            mergeResults();
        }
    }

    /**
     * Склеивание всех файлов от Reduce задач воркеров в результат
     */
    private void mergeResults() {
        try (PrintWriter writer = new PrintWriter(resultFile)) {
            for (String reduceResultFile : reduceResults) {
                var path = Paths.get(reduceResultFile);
                if (Files.exists(path)) {
                    List<String> lines = Files.readAllLines(path);
                    for (String line : lines) {
                        writer.println(line);
                    }
                }
            }

            cleanupTempFiles();

        } catch (IOException e) {
            System.err.println("Error while merging results: " + e.getMessage());
        }
    }

    /**
     * Удаление временных файлов от воркеров после завершения обработки
     */
    private void cleanupTempFiles() {
        try {

            Files.walk(Paths.get(tempFilesDir))
                    .filter(Files::isRegularFile)
                    .filter(p -> p.toString().endsWith(".tmp"))
                    .forEach(p -> {
                        try {
                            Files.delete(p);
                        } catch (IOException ignored) {
                        }
                    });
        } catch (IOException e) {
            System.out.println("Error cleaning up temp files " + e.getMessage());
        }
    }

    /**
     * Получение задачи для воркеров
     *
     * @return Runnable с задачей
     */
    public Runnable getTask() {
        if (allDone) {
            return null;
        }
        return taskQueue.poll();
    }

    /**
     * Выполнены ли все задачи
     *
     * @return true выполнены, false не выполнены
     */
    public synchronized boolean isDone() {
        return allDone;
    }
}