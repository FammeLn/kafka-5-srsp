package com.kafka.eventlogger;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

/**
 * EventProducer отвечает за отправку событий в Kafka.
 * 
 * Связь с главами:
 * - Глава 3 (Kafka Producers): конструкция producer, синхронная/асинхронная отправка,
 *                              конфигурация (acks, retries), сериализация
 * - Глава 2 (Installing Kafka): конфигурация bootstrap.servers, лучшие практики
 * - Глава 7 (Reliable Data Delivery): конфигурация надежности (acks=all, retries)
 * 
 * Стратегия надежности:
 * - acks=all: ждёт подтверждения от всех in-sync реплик (ISR)
 * - retries: количество повторов при ошибке сети
 * - min.insync.replicas: минимум реплик для acks=all
 */
public class EventProducer {
    
    private static final Logger logger = LoggerFactory.getLogger(EventProducer.class);
    
    private KafkaProducer<String, String> producer;
    private String topicName;

    /**
     * Конструктор с параметрами подключения
     * 
     * @param bootstrapServers адрес(а) Kafka брокеров (например, "localhost:9092")
     * @param topicName название топика для отправки событий
     */
    public EventProducer(String bootstrapServers, String topicName) {
        this.topicName = topicName;
        this.producer = new KafkaProducer<>(createProducerProperties(bootstrapServers));
        logger.info("EventProducer инициализирован для топика: {}", topicName);
    }

    /**
     * Создает свойства Producer'а с конфигурацией надежности.
     * 
     * Ключевые конфигурации:
     * 
     * 1. bootstrap.servers: адрес брокеров для первоначального подключения
     *    Глава 2: это основной параметр конфигурации Kafka
     * 
     * 2. acks: уровень гарантии доставки
     *    - acks=0: Producer не ждет подтверждения (самый быстрый, но ненадежный)
     *    - acks=1: ждет подтверждения от лидера партии
     *    - acks=all: ждет подтверждения от всех ISR (самый надежный, медленнее)
     *    Глава 7: для надежной доставки должно быть acks=all
     * 
     * 3. retries: количество повторов при ошибке
     *    Глава 7: увеличение retries улучшает надежность при временных сбоях
     * 
     * 4. max.in.flight.requests.per.connection: сколько запросов может быть в полете одновременно
     *    Важно для сохранения порядка при retries=true
     * 
     * 5. linger.ms: время ожидания перед отправкой батча (улучшает пропускную способность)
     *    Глава 3: батчинг - способ оптимизации производительности
     * 
     * 6. batch.size: размер батча в байтах
     * 
     * 7. key.serializer, value.serializer: сериализаторы для ключа и значения
     *    Глава 3: Producer должен конвертировать объекты в байты
     * 
     * @param bootstrapServers адреса брокеров
     * @return Properties объект с конфигурацией
     */
    private static Properties createProducerProperties(String bootstrapServers) {
        Properties props = new Properties();

        // Основная конфигурация подключения
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // === КОНФИГУРАЦИЯ НАДЕЖНОСТИ (Глава 7) ===
        
        // acks=all: самый высокий уровень надежности
        // гарантирует, что все in-sync replicas получили сообщение
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        
        // retries: максимальное количество повторов при ошибке
        // отрицательное значение = бесконечные повторы (рекомендуется в современных версиях)
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        
        // max.in.flight.requests.per.connection: макс одновременных запросов
        // = 1 гарантирует строгий порядок при retries
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);

        // === ОПТИМИЗАЦИЯ ПРОИЗВОДИТЕЛЬНОСТИ ===
        
        // linger.ms: ждать до 10ms перед отправкой, чтобы накопить батч
        // улучшает пропускную способность за счет небольшой задержки
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        
        // batch.size: размер батча в байтах (16KB)
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        
        // compression.type: сжатие данных (уменьшает размер передачи)
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");

        // === СЕРИАЛИЗАЦИЯ (Глава 3) ===
        
        // key.serializer: конвертирует ключ в байты
        // используем StringSerializer для строковых ключей
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        // value.serializer: конвертирует значение (Event в JSON) в байты
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // === ТАЙМАУТЫ ===
        
        // request.timeout.ms: таймаут для отправки запроса на брокер
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);
        
        return props;
    }

    /**
     * Синхронно отправляет событие в Kafka.
     * Блокирует поток до получения подтверждения.
     * 
     * Глава 3: Синхронная отправка гарантирует, что мы знаем, успешно ли отправилось.
     * Недостаток: потенциально медленнее, чем асинхронная.
     * 
     * @param event событие для отправки
     * @return RecordMetadata с информацией о партии, смещении и другими метаданными
     * @throws Exception при ошибке отправки
     */
    public RecordMetadata sendSync(Event event) throws ExecutionException, InterruptedException {
        String key = event.getSource();  // используем source как ключ для распределения по партициям
        String value = event.toJson();    // сериализуем событие в JSON
        
        ProducerRecord<String, String> record = new ProducerRecord<>(
                topicName,
                key,
                value
        );
        
        try {
            // Отправляем и ждем результат (блокирует поток)
            Future<RecordMetadata> future = producer.send(record);
            RecordMetadata metadata = future.get();  // блокирующий вызов
            
            logger.debug("Событие отправлено: partition={}, offset={}, timestamp={}",
                    metadata.partition(),
                    metadata.offset(),
                    metadata.timestamp());
            
            return metadata;
        } catch (ExecutionException e) {
            logger.error("Ошибка при отправке события: {}", e.getMessage());
            throw e;
        }
    }

    /**
     * Асинхронно отправляет событие в Kafka.
     * Не блокирует поток, вызов колбэка при завершении.
     * 
     * Глава 3: Асинхронная отправка позволяет отправлять много событий параллельно,
     * что улучшает пропускную способность.
     * 
     * @param event событие для отправки
     * @param callback функция для обработки результата (опционально null)
     */
    public void sendAsync(Event event, EventProducerCallback callback) {
        String key = event.getSource();
        String value = event.toJson();
        
        ProducerRecord<String, String> record = new ProducerRecord<>(
                topicName,
                key,
                value
        );
        
        // Отправляем асинхронно с колбэком
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                logger.error("Ошибка при асинхронной отправке: {}", exception.getMessage());
                if (callback != null) {
                    callback.onError(event, exception);
                }
            } else {
                logger.debug("Событие успешно отправлено: partition={}, offset={}",
                        metadata.partition(),
                        metadata.offset());
                if (callback != null) {
                    callback.onSuccess(event, metadata);
                }
            }
        });
    }

    /**
     * Асинхронно отправляет событие без колбэка
     */
    public void sendAsync(Event event) {
        sendAsync(event, null);
    }

    /**
     * Закрывает producer и освобождает ресурсы.
     * ВАЖНО: всегда вызывать при завершении приложения!
     * 
     * Глава 3: правильное управление ресурсами предотвращает утечки
     */
    public void close() {
        if (producer != null) {
            // Даёт время на отправку оставшихся сообщений
            producer.flush();
            producer.close();
            logger.info("EventProducer закрыт");
        }
    }

    /**
     * Интерфейс колбэка для обработки результатов асинхронной отправки
     */
    public interface EventProducerCallback {
        void onSuccess(Event event, RecordMetadata metadata);
        void onError(Event event, Exception exception);
    }
}
