package com.kafka.eventlogger;

import com.google.gson.Gson;
import com.google.gson.annotations.SerializedName;
import java.io.Serializable;
import java.time.Instant;

/**
 * Класс Event представляет событие, которое будет отправляться в Kafka.
 * 
 * Связь с главами:
 * - Глава 3 (Producers): используется как объект для сериализации при отправке в Kafka
 * - Глава 4 (Consumers): десериализуется при получении из Kafka
 * - Глава 6 (Internals): понимание формата данных и их хранения в партициях
 * 
 * Важно: В реальных системах нужно учитывать схему данных и версионирование.
 */
public class Event implements Serializable {
    
    private static final long serialVersionUID = 1L;
    private static final Gson gson = new Gson();

    /**
     * Уникальный идентификатор события
     */
    private String eventId;

    /**
     * Временная метка события (миллисекунды с начала эпохи)
     * Глава 3: используется как timestamp-сообщения в Kafka для упорядочения
     */
    @SerializedName("timestamp_ms")
    private long timestampMs;

    /**
     * Тип события (INFO, WARNING, ERROR, DEBUG)
     * Определяет категорию события для фильтрации и обработки
     */
    @SerializedName("event_type")
    private String eventType;

    /**
     * Источник события (например, "UserService", "PaymentService")
     * Помогает отследить, из какого компонента пришло событие
     */
    @SerializedName("source")
    private String source;

    /**
     * Сообщение события
     */
    @SerializedName("message")
    private String message;

    /**
     * Дополнительные данные (например, ID пользователя, баланс счета)
     */
    @SerializedName("metadata")
    private String metadata;

    // Конструкторы

    /**
     * Пустой конструктор для этап десериализации
     */
    public Event() {
        this.eventId = generateEventId();
        this.timestampMs = System.currentTimeMillis();
    }

    /**
     * Полный конструктор события
     */
    public Event(String eventType, String source, String message, String metadata) {
        this();
        this.eventType = eventType;
        this.source = source;
        this.message = message;
        this.metadata = metadata;
    }

    /**
     * Конструктор без metadata
     */
    public Event(String eventType, String source, String message) {
        this(eventType, source, message, "");
    }

    // Получение и установка полей

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public long getTimestampMs() {
        return timestampMs;
    }

    public void setTimestampMs(long timestampMs) {
        this.timestampMs = timestampMs;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    public String getMetadata() {
        return metadata;
    }

    public void setMetadata(String metadata) {
        this.metadata = metadata;
    }

    // Сериализация и десериализация

    /**
     * Сериализует объект Event в JSON-строку
     * Используется в EventProducer для отправки в Kafka
     * 
     * @return JSON-представление события
     */
    public String toJson() {
        return gson.toJson(this);
    }

    /**
     * Десериализует JSON-строку обратно в объект Event
     * Используется в EventConsumer при получении из Kafka
     * 
     * @param json JSON-строка события
     * @return объект Event
     */
    public static Event fromJson(String json) {
        return gson.fromJson(json, Event.class);
    }

    /**
     * Преобразует Event в байты для отправки в Kafka
     * Глава 3: Producer должен сериализовать данные перед отправкой
     * 
     * @return байтовое представление события
     */
    public byte[] toBytes() {
        return toJson().getBytes();
    }

    /**
     * Восстанавливает Event из байтов
     * Глава 4: Consumer получает байты и должен десериализовать
     * 
     * @param bytes байтовое представление события
     * @return объект Event
     */
    public static Event fromBytes(byte[] bytes) {
        return fromJson(new String(bytes));
    }

    // Утилиты

    /**
     * Генерирует уникальный ID события
     * В реальных системах используются UUID или ID из базы данных
     */
    private String generateEventId() {
        return java.util.UUID.randomUUID().toString();
    }

    @Override
    public String toString() {
        return "Event{" +
                "eventId='" + eventId + '\'' +
                ", timestampMs=" + timestampMs +
                ", eventType='" + eventType + '\'' +
                ", source='" + source + '\'' +
                ", message='" + message + '\'' +
                ", metadata='" + metadata + '\'' +
                '}';
    }

    /**
     * Формирует красивый вывод события для консоли
     */
    public String toDisplayString() {
        return String.format("[%s] %-8s | %s | %s | %s",
                formatTimestamp(timestampMs),
                eventType,
                source,
                message,
                metadata.isEmpty() ? "-" : metadata);
    }

    /**
     * Форматирует временную метку в читаемый формат
     */
    private static String formatTimestamp(long timestampMs) {
        return new java.text.SimpleDateFormat("HH:mm:ss.SSS")
                .format(new java.util.Date(timestampMs));
    }
}
