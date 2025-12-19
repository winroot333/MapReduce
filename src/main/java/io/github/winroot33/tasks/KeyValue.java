package io.github.winroot33.tasks;

/**
 * KeyValue для работы Map функции
 *
 * @param key   Ключ
 * @param value Значение
 */
public record KeyValue(String key, String value) {
    @Override
    public String toString() {
        return key + " " + value;
    }
}
