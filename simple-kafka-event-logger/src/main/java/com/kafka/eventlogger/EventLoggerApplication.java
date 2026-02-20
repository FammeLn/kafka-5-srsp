package com.kafka.eventlogger;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * EventLoggerApplication - главное приложение для логирования событий Kafka.
 * 
 * Это консольное приложение демонстрирует все основные концепции из первых 7 глав
 * "Kafka: The Definitive Guide":
 * 
 * - Глава 1: Основные концепции Kafka (topics, partitions, brokers)
 * - Глава 2: Установка и конфигурация (bootstrap.servers, логи)
 * - Глава 3: Producers (отправка событий, конфигурация надежности)
 * - Глава 4: Consumers (получение событий, consumer groups, offsets)
 * - Глава 5: AdminClient (创建、管理 topicos)
 * - Глава 6: Internals (понимание партиций, лидеров, ISR)
 * - Глава 7: Надежность (acks, retries, commits, изоляция)
 * 
 * Архитектура приложения:
 * 1. EventProducer: отправляет события в топик "events" (асинхронно)
 * 2. EventConsumer: получает события из топика и выводит в консоль
 * 3. KafkaAdminManager: создает/удаляет топик при запуске/остановке
 * 4. Event: модель данных для событий
 * 
 * Поток выполнения:
 * 1. Инициализация AdminClient, создание топика
 * 2. Запуск EventConsumer в отдельном потоке
 * 3. Интерактивный ввод из консоли для создания событий
 * 4. Отправка событий через Producer
 * 5. Consumer автоматически получает и выводит события
 * 6. Остановка при вводе "exit"
 */
public class EventLoggerApplication {
    
    private static final Logger logger = LoggerFactory.getLogger(EventLoggerApplication.class);
    
    // Константы конфигурации подключения
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TOPIC_NAME = "events";
    private static final String CONSUMER_GROUP_ID = "event-logger-group";
    
    // Для отслеживания статистики
    private static final AtomicInteger eventsSent = new AtomicInteger(0);
    private static final AtomicInteger eventsConsumed = new AtomicInteger(0);

    public static void main(String[] args) {
        logger.info("=== Запуск EventLoggerApplication ===");
        logger.info("Kafka Bootstrap Servers: {}", BOOTSTRAP_SERVERS);
        logger.info("Topic: {}", TOPIC_NAME);

        // Инициализация компонентов
        KafkaAdminManager adminManager = null;
        EventProducer producer = null;
        EventConsumer consumer = null;
        Thread consumerThread = null;

        try {
            // === ГЛАВА 5: Использование AdminClient для управления топиками ===
            adminManager = new KafkaAdminManager(BOOTSTRAP_SERVERS);

            // Проверяем, существует ли топик
            if (!adminManager.topicExists(TOPIC_NAME)) {
                logger.info("Топик не существует, создаем...");
                adminManager.createTopicWithDefaults(TOPIC_NAME);
            } else {
                logger.info("Топик '{}' уже существует", TOPIC_NAME);
            }

            // Выводим информацию о топике (Глава 6: внутренняя структура)
            var topicInfo = adminManager.describeTopicInfo(TOPIC_NAME);
            if (topicInfo.isPresent()) {
                logger.info("Информация о топике:\n{}", topicInfo.get());
            }

            // === ГЛАВА 3 & 4: Инициализация Producer и Consumer ===
            
            // Producer для отправки событий
            producer = new EventProducer(BOOTSTRAP_SERVERS, TOPIC_NAME);

            // Consumer для получения событий
            consumer = new EventConsumer(BOOTSTRAP_SERVERS, TOPIC_NAME, CONSUMER_GROUP_ID);

            // === Запуск Consumer в отдельном потоке (Poll Loop из Главы 4) ===
            
            // CountDownLatch для синхронизации потока consumer'а
            CountDownLatch consumerStarted = new CountDownLatch(1);
            
            consumerThread = consumer.startPollingLoopAsync(
                    new ConsumerEventHandler(consumerStarted),
                    EventConsumer.CommitType.SYNC
            );
            
            // Ждем, пока consumer подпишется и начнет polling
            if (!consumerStarted.await(5, TimeUnit.SECONDS)) {
                logger.warn("Consumer не стартовал за отведенное время");
            }

            // === Интерактивный ввод для создания событий ===
            startInteractiveInput(producer);

            // Ждем завершения consumer потока
            if (consumerThread != null) {
                consumerThread.join(5000);
            }

        } catch (Exception e) {
            logger.error("Критическая ошибка в приложении: {}", e.getMessage(), e);
        } finally {
            // === Очистка ресурсов ===
            if (consumer != null) {
                consumer.stopPolling();
                try {
                    Thread.sleep(500);  // даем время на остановку
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                consumer.close();
            }

            if (producer != null) {
                producer.close();
            }

            // Удаляем топик при завершении (опционально)
            if (adminManager != null) {
                // Раскомментируйте для удаления топика при остановке:
                // adminManager.deleteTopic(TOPIC_NAME);
                adminManager.close();
            }

            logger.info("=== Приложение остановлено ===");
            logger.info("Отправлено событий: {}, Получено событий: {}",
                    eventsSent.get(), eventsConsumed.get());
        }
    }

    /**
     * Запускает интерактивный ввод для создания событий
     * Пользователь может вводить события в формате:
     * type|source|message[|metadata]
     * 
     * Пример:
     * INFO|UserService|Пользователь вошел|userId=123
     * ERROR|PaymentService|Ошибка платежа|orderId=456
     * exit
     */
    private static void startInteractiveInput(EventProducer producer) {
        logger.info("Введите события в формате: type|source|message[|metadata]");
        logger.info("Примеры:");
        logger.info("  INFO|UserService|Новый пользователь|userId=123");
        logger.info("  ERROR|PaymentService|Ошибка платежа|orderId=456");
        logger.info("  WARNING|Database|Медленный запрос|duration=5000ms");
        logger.info("Введите 'exit' для выхода и 'help' для помощи");
        logger.info("==================================================");

        try (BufferedReader reader = new BufferedReader(new InputStreamReader(System.in))) {
            String line;
            while ((line = reader.readLine()) != null) {
                line = line.trim();

                if (line.isEmpty()) {
                    continue;
                }

                if (line.equalsIgnoreCase("exit")) {
                    logger.info("Выход по команде пользователя");
                    break;
                }

                if (line.equalsIgnoreCase("help")) {
                    printHelp();
                    continue;
                }

                if (line.equalsIgnoreCase("stats")) {
                    logger.info("Статистика: Отправлено={}, Получено={}",
                            eventsSent.get(), eventsConsumed.get());
                    continue;
                }

                // Парсим ввод: type|source|message[|metadata]
                String[] parts = line.split("\\|", 4);
                if (parts.length < 3) {
                    logger.warn("Неверный формат. Используйте: type|source|message[|metadata]");
                    continue;
                }

                String eventType = parts[0].toUpperCase();
                String source = parts[1];
                String message = parts[2];
                String metadata = parts.length > 3 ? parts[3] : "";

                // Создаем событие и отправляем асинхронно
                Event event = new Event(eventType, source, message, metadata);
                
                producer.sendAsync(event, new EventProducer.EventProducerCallback() {
                    @Override
                    public void onSuccess(Event e, org.apache.kafka.clients.producer.RecordMetadata metadata) {
                        eventsSent.incrementAndGet();
                        logger.info("✓ Событие отправлено [partition={}, offset={}]",
                                metadata.partition(),
                                metadata.offset());
                    }

                    @Override
                    public void onError(Event e, Exception exception) {
                        logger.error("✗ Ошибка отправки события: {}", exception.getMessage());
                    }
                });

            }
        } catch (Exception e) {
            logger.error("Ошибка при чтении ввода: {}", e.getMessage());
        }
    }

    /**
     * Выводит справку по использованию
     */
    private static void printHelp() {
        System.out.println("\n=== Справка ===");
        System.out.println("Формат события: type|source|message[|metadata]");
        System.out.println("");
        System.out.println("Параметры:");
        System.out.println("  type      - Тип события (INFO, WARNING, ERROR, DEBUG)");
        System.out.println("  source    - Источник события (например, UserService)");
        System.out.println("  message   - Текст сообщения");
        System.out.println("  metadata  - Опциональные дополнительные данные");
        System.out.println("");
        System.out.println("Команды:");
        System.out.println("  help      - Показать эту справку");
        System.out.println("  stats     - Показать статистику");
        System.out.println("  exit      - Выход из приложения");
        System.out.println("");
        System.out.println("Примеры:");
        System.out.println("  INFO|App|Инициализация приложения");
        System.out.println("  ERROR|DB|Ошибка подключения к БД|retry=3");
        System.out.println("  WARNING|Cache|Недостаточно памяти|freeMemory=100MB");
        System.out.println("==============\n");
    }

    /**
     * Обработчик события Consumer'а
     * Глава 4: этот callback вызывается для каждого полученного сообщения в poll loop
     */
    private static class ConsumerEventHandler implements EventConsumer.EventConsumerCallback {
        
        private final CountDownLatch startedLatch;

        ConsumerEventHandler(CountDownLatch startedLatch) {
            this.startedLatch = startedLatch;
        }

        @Override
        public void onEvent(Event event, ConsumerRecord<String, String> record) {
            // Сигнализируем, что consumer успешно стартовал
            startedLatch.countDown();

            eventsConsumed.incrementAndGet();

            // Выводим полученное событие
            logger.info("📨 Получено: {}", event.toDisplayString());
            logger.debug("  Метаданные: partition={}, offset={}, timestamp={}",
                    record.partition(),
                    record.offset(),
                    record.timestamp());
        }

        @Override
        public void onError(Exception exception) {
            logger.error("⚠ Ошибка обработки события: {}", exception.getMessage());
        }
    }
}
