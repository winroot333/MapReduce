package io.github.winroot33.tasks;

import java.util.List;

/**
 * Интерфейс для пользовательских функций преобразования строки полученной из файла в список KeyValue,
 * например по количеству слов.
 */
@FunctionalInterface
public interface MapTask {
    List<KeyValue> map(String content);
}
