package io.github.winroot33.tasks;

import java.util.List;

/**
 * Интерфейс для пользовательских функций по подсчету и обработке списка значений по каждому ключу
 */
@FunctionalInterface
public interface ReduceTask {
    String reduce(String key, List<String> values);
}
