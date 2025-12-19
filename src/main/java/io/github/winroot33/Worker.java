package io.github.winroot33;

import lombok.RequiredArgsConstructor;

/**
 * Класс воркера для выполнения map reduce задач
 */
@RequiredArgsConstructor
public class Worker implements Runnable {
    private final Coordinator coordinator;

    /***
     * Запуск потока с воркером который будет получать и выполнять задачи.
     */
    @Override
    public void run() {
        while (!Thread.currentThread().isInterrupted()) {
            Runnable task = coordinator.getTask();

            if (task == null) {
                if (coordinator.isDone()) {
                    break;
                }
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    break;
                }
                continue;
            }

            task.run();
        }
    }
}