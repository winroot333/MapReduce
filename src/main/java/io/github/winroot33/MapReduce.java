package io.github.winroot33;

import io.github.winroot33.tasks.MapTask;
import io.github.winroot33.tasks.ReduceTask;

import java.util.ArrayList;
import java.util.List;

/**
 * Основной класс для Map Reduce задач. Создает и запускает координатора, воркеров.
 * Принимает пользовательские функции для Map и Reduce задач
 */
public class MapReduce {
    private static final String TEMP_FILES_DIR = "./temp/";

    private final Coordinator coordinator;
    private final List<Thread> workers = new ArrayList<>();

    /**
     * Конструктор с необходимыми значениями
     *
     * @param workerCount       Количество потоков воркеров которые будут создаваться
     * @param inputFiles        Список входных файлы для обработки, в виде списка с их именами
     * @param resultFile        Имя файла куда будет записан файл с результатом выполнения
     * @param reduceBucketCount Количество бакетов на которые будет разделен каждый файл
     * @param mapFunction       Пользовательская Map функция
     * @param reduceFunction    Пользовательская Reduce функция
     */
    public MapReduce(int workerCount, List<String> inputFiles, String resultFile,
                     int reduceBucketCount, MapTask mapFunction, ReduceTask reduceFunction) {

        this.coordinator = new Coordinator(TEMP_FILES_DIR, inputFiles, resultFile,
                reduceBucketCount, mapFunction, reduceFunction);

        for (int i = 0; i < workerCount; i++) {
            workers.add(new Thread(new Worker(coordinator)));
        }
    }

    /**
     * Запуск выполнения задач, координатора и потоков
     */
    public void start() {
        coordinator.start();

        for (Thread worker : workers) {
            worker.start();
        }
    }

    /**
     * Ожидание завершения работы всех воркеров
     */
    public void waitForCompletion() throws InterruptedException {
        for (Thread worker : workers) {
            worker.join();
        }
    }
}