package com.kafka.eventlogger;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

/**
 * EventConsumer отвечает за получение событий из Kafka.
 * 
 * Связь с главами:
 * - Глава 4 (Kafka Consumers): создание consumer, poll loop, конфигурация,
 *                              commits и offsets, десериализация
 * - Глава 7 (Reliable Data Delivery): конфигурация надежности (auto.commit.offset,
 *                                      isolation.level)
 * 
 * Ключевые концепции:
 * 1. Consumer Group: группа потребителей для параллельной обработки партий
 * 2. Offsets: позиция в топике, где потребитель остановился
 * 3. Commits: сохранение позиции для восстановления после перезагрузки
 * 4. Rebalance: переназначение партий между потребителями при добавлении/удалении
 * 5. Poll Loop: основной цикл получения сообщений
 */
public class EventConsumer {
    
    private static final Logger logger = LoggerFactory.getLogger(EventConsumer.class);
    
    private KafkaConsumer<String, String> consumer;
    private String topicName;
    private String groupId;
    private volatile boolean running = false;

    /**
     * Конструктор Consumer'а
     * 
     * @param bootstrapServers адреса брокеров
     * @param topicName название топика для подписки
     * @param groupId ID группы потребителей (для управления offsets)
     */
    public EventConsumer(String bootstrapServers, String topicName, String groupId) {
        this.topicName = topicName;
        this.groupId = groupId;
        this.consumer = new KafkaConsumer<>(createConsumerProperties(bootstrapServers, groupId));
        logger.info("EventConsumer инициализирован: topic={}, groupId={}", topicName, groupId);
    }

    /**
     * Создает свойства Consumer'а с конфигурацией надежности.
     * 
     * Ключевые конфигурации:
     * 
     * 1. bootstrap.servers: адреса брокеров
     *    Глава 2: основной параметр для подключения
     * 
     * 2. group.id: ID группы потребителей
     *    Глава 4: потребители в одной группе разделяют обработку партий
     *    Consumer Group координирует через брокер, отслеживая offsets
     * 
     * 3. enable.auto.commit: автоматически ли сохранять offset после poll
     *    Глава 4, 7: enable.auto.commit=false для большего контроля над надежностью
     *    с enable.auto.commit=true может потеряться обработанные сообщения при крахе
     * 
     * 4. auto.offset.reset: что делать, если нет сохраненного offset
     *    - "earliest": читать с начала топика (для обработки всех сообщений)
     *    - "latest": читать только новые сообщения (для новых потребителей)
     * 
     * 5. key.deserializer, value.deserializer: десериализаторы
     *    Глава 4: конвертируют байты из Kafka обратно в объекты
     * 
     * 6. max.poll.records: максимум записей в одном poll() вызове
     *    Глава 4: батчинг для обработки нескольких сообщений одновременно
     * 
     * 7. session.timeout.ms: таймаут для обнаружения сбоя потребителя
     *    Если потребитель не отправляет heartbeat, группа считает его мертвым
     * 
     * 8. heartbeat.interval.ms: интервал отправки heartbeat'ов координатору
     *    Глава 4: heartbeat'ы показывают, что потребитель еще живой
     * 
     * 9. isolation.level: какие записи видны потребителю
     *    Глава 7: READ_COMMITTED видит только завершенные транзакции (для надежности)
     * 
     * @param bootstrapServers адреса брокеров
     * @param groupId ID группы потребителей
     * @return Properties объект с конфигурацией
     */
    private static Properties createConsumerProperties(String bootstrapServers, String groupId) {
        Properties props = new Properties();

        // Основная конфигурация подключения
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // === КОНФИГУРАЦИЯ ГРУППЫ (Глава 4) ===
        
        // group.id: ID группы потребителей
        // все потребители с одинаковым group.id будут разделять обработку партий
        // система автоматически перенесет партии между потребителями при их добавлении/удалении (rebalance)
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);

        // === КОНФИГУРАЦИЯ OFFSETS (Глава 4, Глава 7) ===
        
        // enable.auto.commit: автоматически ли сохранять offset
        // false = вручную вызывать commitSync()/commitAsync() для большего контроля
        // Глава 7: для надежной доставки (без потери сообщений) нужно enable.auto.commit=false
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        // auto.offset.reset: что делать, если нет сохраненного offset
        // "earliest" = начать с самого начала (для полной обработки)
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        
        // auto.commit.interval.ms: интервал автокоммита (если enable.auto.commit=true)
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 5000);

        // === КОНФИГУРАЦИЯ POLL (Глава 4) ===
        
        // max.poll.records: максимум записей, которые вернет poll()
        // меньшее значение = чаще сохраняем состояние, меньше теряем при сбое
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        
        // max.poll.interval.ms: макс время между poll() вызовами
        // если потребитель не вызовет poll за это время, группа считает его мертвым
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);

        // === КОНФИГУРАЦИЯ HEARTBEAT (Глава 4) ===
        
        // session.timeout.ms: таймаут сессии потребителя
        // если брокер не видит heartbeat'ы в течение этого времени, потребитель исключается
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10000);
        
        // heartbeat.interval.ms: как часто отправляются heartbeat'ы
        // должно быть меньше, чем session.timeout.ms / 3
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000);

        // === КОНФИГУРАЦИЯ НАДЕЖНОСТИ (Глава 7) ===
        
        // isolation.level: какие записи видит потребитель
        // "read_uncommitted" (по умолчанию): видит все записи, даже незафиксированные транзакции
        // "read_committed": видит только завершенные транзакции (безопаснее, но медленнее)
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        // === СЕРИАЛИЗАЦИЯ (Глава 4) ===
        
        // key.deserializer: десериализует ключ из байтов
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        
        // value.deserializer: десериализует значение (JSON Event) из байтов
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        // === ТАЙМАУТЫ ===
        
        // request.timeout.ms: таймаут для запросов на брокер
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 40000);

        return props;
    }

    /**
     * Подписывает потребителя на топик и запускает poll loop.
     * 
     * Глава 4: poll loop - основной механизм получения сообщений
     * Consumer.poll(Duration) возвращает батч сообщений (ConsumerRecords)
     * Каждая итерация цикла:
     * 1. Отправляет heartbeat координатору (для отслеживания живого потребителя)
     * 2. Проверяет, не было ли rebalance'а (переназначения партий)
     * 3. Получает новые сообщения
     * 4. Обработчик обрабатывает каждое сообщение
     * 5. Сохраняет offset (CommitType определяет синхронно или асинхронно)
     * 
     * @param recordHandler функция для обработки каждого события
     * @param commitType тип сохранения offset'ов (SYNC, ASYNC, MANUAL)
     */
    public void startPollingLoop(EventConsumerCallback recordHandler, CommitType commitType) {
        try {
            // Подписываемся на топик
            consumer.subscribe(Arrays.asList(topicName));
            logger.info("Подписались на топик: {}", topicName);
            
            running = true;
            
            while (running) {
                // poll(Duration timeout): получить батч сообщений
                // timeout определяет максимальное время ожидания при отсутствии сообщений
                // Глава 4: типичное значение 100-1000ms
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                
                if (records.isEmpty()) {
                    logger.trace("Нет новых сообщений");
                    continue;
                }
                
                logger.debug("Получено {} сообщений из топика {}", records.count(), topicName);
                
                // Обработка каждого сообщения
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        // Десериализуем JSON в объект Event
                        Event event = Event.fromJson(record.value());
                        
                        // Вызываем callback для обработки события
                        // Глава 4: обработчик запущен в потоке consumer'а,
                        // он должен быстро обрабатывать, иначе рискует не отправить heartbeat
                        recordHandler.onEvent(event, record);
                        
                    } catch (Exception e) {
                        logger.error("Ошибка при обработке сообщения: {}", e.getMessage(), e);
                        recordHandler.onError(e);
                    }
                }
                
                // Сохраняем offset'ы (Глава 7)
                switch (commitType) {
                    case SYNC:
                        // commitSync: блокирует до завершения сохранения на брокер
                        // гарантирует, что offset сохранен перед продолжением
                        // медленнее, но безопаснее
                        consumer.commitSync();
                        logger.trace("Offsets синхронно сохранены");
                        break;
                    case ASYNC:
                        // commitAsync: не блокирует, сохраняет асинхронно
                        // быстрее, но есть риск потери данных при крахе перед сохранением
                        // Глава 7: асинхронный коммит менее надежен
                        consumer.commitAsync((offsets, exception) -> {
                            if (exception != null) {
                                logger.warn("Ошибка при асинхронном commitAsync: {}", exception.getMessage());
                            } else {
                                logger.trace("Offsets асинхронно сохранены");
                            }
                        });
                        break;
                    case MANUAL:
                        // Не сохраняем автоматически, оставляем для ручного управления
                        // позволяет приложению решать, когда сохранять offset
                        logger.trace("Offsets не сохранены (MANUAL режим)");
                        break;
                }
            }
        } catch (WakeupException e) {
            // WakeupException: специальное исключение для остановки poll loop
            if (running) {
                logger.warn("Poll loop прерван");
            }
        } catch (Exception e) {
            logger.error("Критическая ошибка в poll loop: {}", e.getMessage(), e);
        } finally {
            try {
                // При выходе: последний коммит остановки перед закрытием
                consumer.commitSync();
            } catch (Exception e) {
                logger.warn("Ошибка при финальном commitSync: {}", e.getMessage());
            } finally {
                close();
            }
        }
    }

    /**
     * Запускает poll loop с синхронным сохранением offset'ов (рекомендуется для надежности)
     */
    public void startPollingLoop(EventConsumerCallback recordHandler) {
        startPollingLoop(recordHandler, CommitType.SYNC);
    }

    /**
     * Запускает poll loop в отдельном потоке
     */
    public Thread startPollingLoopAsync(EventConsumerCallback recordHandler, CommitType commitType) {
        Thread thread = new Thread(() -> startPollingLoop(recordHandler, commitType));
        thread.setDaemon(false);
        thread.setName("EventConsumer-PollingThread");
        thread.start();
        return thread;
    }

    /**
     * Запускает poll loop в отдельном потоке (синхронный коммит)
     */
    public Thread startPollingLoopAsync(EventConsumerCallback recordHandler) {
        return startPollingLoopAsync(recordHandler, CommitType.SYNC);
    }

    /**
     * Петля опроса (для использования в try-with-resources)
     */
    public void stopPolling() {
        running = false;
        if (consumer != null) {
            consumer.wakeup();  // Прерывает poll() и вызывает WakeupException
            logger.info("Сигнал остановки poll loop отправлен");
        }
    }

    /**
     * Закрывает consumer и освобождает ресурсы.
     */
    public void close() {
        if (consumer != null) {
            consumer.close();
            logger.info("EventConsumer закрыт");
        }
    }

    /**
     * Интерфейс для обработки каждого полученного события
     */
    public interface EventConsumerCallback {
        /**
         * Вызывается при получении события
         * 
         * @param event десериализованное событие
         * @param record исходная запись из Kafka (для доступа к метаданным)
         */
        void onEvent(Event event, ConsumerRecord<String, String> record);

        /**
         * Вызывается при ошибке обработки события
         */
        void onError(Exception exception);
    }

    /**
     * Тип сохранения offset'ов (Глава 7, 4)
     */
    public enum CommitType {
        /**
         * Синхронное сохранение: блокирует до завершения
         * Гарантирует, что offset сохранен перед продолжением
         * Рекомендуется для надежности (ценой производительности)
         */
        SYNC,
        
        /**
         * Асинхронное сохранение: не блокирует
         * Быстрее, но есть риск потери данных при крахе
         * Используется, когда производительность критична
         */
        ASYNC,
        
        /**
         * Ручное управление: приложение ссамо решает, когда сохранять
         * Максимальный контроль, но требует больше кода
         */
        MANUAL
    }

    /**
     * Получает текущие offset'ы для всех партий в группе
     */
    public void printCurrentOffsets() {
        consumer.partitions(topicName).forEach(partition -> {
            long offset = consumer.position(partition);
            logger.info("Partition {} - Current offset: {}", partition.partition(), offset);
        });
    }
}
