# Примеры использования Simple Kafka Event Logger

Этот документ содержит практические примеры для различных сценариев использования проекта.

---

## 📋 Пример 1: Базовое использование приложения

### Шаг 1: Запуск Kafka

```bash
# Распакуйте Kafka 3.5.0
cd /opt
tar -xzf kafka_2.13-3.5.0.tgz
cd kafka_2.13-3.5.0

# Запустите Kafka broker (для новых версий ZooKeeper не требуется)
bin/kafka-server-start.sh config/server.properties &
```

### Шаг 2: Сборка проекта

```bash
cd simple-kafka-event-logger
mvn clean package -DskipTests
```

### Шаг 3: Запуск приложения

```bash
mvn exec:java -Dexec.mainClass="com.kafka.eventlogger.EventLoggerApplication"
```

### Шаг 4: Использование интерактивного интерфейса

```
=== Запуск EventLoggerApplication ===
Kafka Bootstrap Servers: localhost:9092
Topic: events

Введите события в формате: type|source|message[|metadata]
help
```

### Пример вывода:

```
help
=== Справка ===
Формат события: type|source|message[|metadata]

Параметры:
  type      - Тип события (INFO, WARNING, ERROR, DEBUG)
  source    - Источник события (например, UserService)
  message   - Текст сообщения
  metadata  - Опциональные дополнительные данные

Команды:
  help      - Показать эту справку
  stats     - Показать статистику
  exit      - Выход из приложения

Примеры:
  INFO|App|Инициализация приложения
  ERROR|DB|Ошибка подключения к БД|retry=3
  WARNING|Cache|Недостаточно памяти|freeMemory=100MB
==============

INFO|UserService|Пользователь зарегистрирован|userId=user-123
✓ Событие отправлено [partition=2, offset=0]
📨 Получено: [14:32:45.123] INFO     | UserService | Пользователь зарегистрирован | userId=user-123

ERROR|PaymentService|Ошибка платежа|orderId=order-456
✓ Событие отправлено [partition=0, offset=1]
📨 Получено: [14:32:50.456] ERROR    | PaymentService | Ошибка платежа | orderId=order-456

stats
Статистика: Отправлено=2, Получено=2
```

---

## 📋 Пример 2: Тестирование Producer'а

Создайте файл `ProducerExample.java`:

```java
package com.kafka.eventlogger.examples;

import com.kafka.eventlogger.Event;
import com.kafka.eventlogger.EventProducer;
import org.apache.kafka.clients.producer.RecordMetadata;

/**
 * Пример использования Producer для отправки событий
 * Демонстрирует синхронную и асинхронную отправку
 */
public class ProducerExample {
    
    public static void main(String[] args) {
        EventProducer producer = new EventProducer("localhost:9092", "events");
        
        try {
            // === Синхронная отправка ===
            
            System.out.println("=== Синхронная отправка ===\n");
            
            Event loginEvent = new Event("INFO", "AuthService", "Пользователь вошел", "userId=user-001");
            RecordMetadata metadata = producer.sendSync(loginEvent);
            
            System.out.printf("Событие отправлено:%n");
            System.out.printf("  Партия: %d%n", metadata.partition());
            System.out.printf("  Offset: %d%n", metadata.offset());
            System.out.printf("  Timestamp: %d%n", metadata.timestamp());
            System.out.printf("  Topic: %s%n%n", metadata.topic());
            
            // === Асинхронная отправка ===
            
            System.out.println("=== Асинхронная отправка (5 событий) ===\n");
            
            for (int i = 1; i <= 5; i++) {
                Event event = new Event(
                    i % 3 == 0 ? "ERROR" : "INFO",
                    "ServiceA",
                    String.format("Операция #%d", i),
                    "duration=" + (100 + i * 10) + "ms"
                );
                
                producer.sendAsync(event, new EventProducer.EventProducerCallback() {
                    @Override
                    public void onSuccess(Event e, RecordMetadata m) {
                        System.out.printf("✓ Событие %d успешно отправлено (partition=%d, offset=%d)%n",
                            i, m.partition(), m.offset());
                    }
                    
                    @Override
                    public void onError(Event e, Exception exception) {
                        System.out.printf("✗ Ошибка отправки события %d: %s%n",
                            i, exception.getMessage());
                    }
                });
            }
            
            // Даем время на отправку асинхронных сообщений
            Thread.sleep(2000);
            
            System.out.println("\nВсе события обработаны!");
            
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            producer.close();
        }
    }
}
```

Запуск:
```bash
javac -cp target/simple-kafka-event-logger-1.0.0-jar-with-dependencies.jar \
    src/main/java/com/kafka/eventlogger/examples/ProducerExample.java
    
java -cp target/simple-kafka-event-logger-1.0.0-jar-with-dependencies.jar: \
    com.kafka.eventlogger.examples.ProducerExample
```

**Ожидаемый вывод:**
```
=== Синхронная отправка ===

Событие отправлено:
  Партия: 1
  Offset: 0
  Timestamp: 1708445565123
  Topic: events

=== Асинхронная отправка (5 событий) ===

✓ Событие 1 успешно отправлено (partition=0, offset=1)
✓ Событие 2 успешно отправлено (partition=1, offset=1)
✓ Событие 3 успешно отправлено (partition=2, offset=0)
✓ Событие 4 успешно отправлено (partition=0, offset=2)
✓ Событие 5 успешно отправлено (partition=1, offset=2)

Все события обработаны!
```

---

## 📋 Пример 3: Тестирование Consumer'а

Создайте файл `ConsumerExample.java`:

```java
package com.kafka.eventlogger.examples;

import com.kafka.eventlogger.Event;
import com.kafka.eventlogger.EventConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Пример использования Consumer для получения и обработки событий
 */
public class ConsumerExample {
    
    public static void main(String[] args) throws InterruptedException {
        EventConsumer consumer = new EventConsumer(
            "localhost:9092",
            "events",
            "example-consumer-group"
        );
        
        System.out.println("=== Запуск Consumer ===\n");
        
        // Запускаем consumer с обработчиком событий
        Thread consumerThread = consumer.startPollingLoopAsync(
            new EventConsumer.EventConsumerCallback() {
                private int eventCount = 0;
                
                @Override
                public void onEvent(Event event, ConsumerRecord<String, String> record) {
                    eventCount++;
                    
                    System.out.printf("[%d] %s%n", eventCount, event.toDisplayString());
                    System.out.printf("    Метаданные: partition=%d, offset=%d, timestamp=%s%n",
                        record.partition(),
                        record.offset(),
                        new java.text.SimpleDateFormat("HH:mm:ss.SSS")
                            .format(new java.util.Date(record.timestamp())));
                }
                
                @Override
                public void onError(Exception exception) {
                    System.err.printf("Ошибка: %s%n", exception.getMessage());
                }
            },
            EventConsumer.CommitType.SYNC
        );
        
        // Потребляем события в течение 30 секунд
        System.out.println("Потребление событий в течение 30 секунд...\n");
        Thread.sleep(30000);
        
        // Останавливаем consumer
        System.out.println("\nОстановка consumer...");
        consumer.stopPolling();
        consumerThread.join();
        consumer.close();
        
        System.out.println("Consumer остановлен");
    }
}
```

---

## 📋 Пример 4: Использование AdminClient

Создайте файл `AdminClientExample.java`:

```java
package com.kafka.eventlogger.examples;

import com.kafka.eventlogger.KafkaAdminManager;

/**
 * Пример использования AdminClient для управления топиками
 */
public class AdminClientExample {
    
    public static void main(String[] args) {
        try (KafkaAdminManager admin = new KafkaAdminManager("localhost:9092")) {
            
            // === Создание топика ===
            System.out.println("=== Создание топиков ===\n");
            
            admin.createTopic("user-events", 3, (short) 1);
            admin.createTopic("payment-events", 5, (short) 1);
            admin.createTopic("system-events", 2, (short) 1);
            
            System.out.println();
            
            // === Список всех топиков ===
            System.out.println("=== Список топиков ===\n");
            
            admin.listTopics().forEach(topic -> System.out.println("  - " + topic));
            
            System.out.println();
            
            // === Информация о топике ===
            System.out.println("=== Информация о топике 'user-events' ===\n");
            
            var topicInfo = admin.describeTopicInfo("user-events");
            if (topicInfo.isPresent()) {
                System.out.println(topicInfo.get());
            }
            
            System.out.println();
            
            // === Проверка существования ===
            System.out.println("=== Проверка существования топиков ===\n");
            
            String[] topicsToCheck = {"user-events", "payment-events", "non-existent"};
            for (String topic : topicsToCheck) {
                boolean exists = admin.topicExists(topic);
                System.out.printf("  %s: %s%n", topic, exists ? "✓ существует" : "✗ не существует");
            }
            
            System.out.println();
            
            // === Удаление топика ===
            System.out.println("=== Удаление топика 'system-events' ===\n");
            
            admin.deleteTopic("system-events");
            System.out.println("Топик удален");
            
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
```

**Ожидаемый вывод:**
```
=== Создание топиков ===

Topик 'user-events' создан с 3 партиями и replicationFactor=1
Topик 'payment-events' создан с 5 партиями и replicationFactor=1
Topик 'system-events' создан с 2 партиями и replicationFactor=1

=== Список топиков ===

  - user-events
  - payment-events
  - system-events
  - events

=== Информация о топике 'user-events' ===

Topic: user-events (partitions: 3)
  Partition 0: Leader=0, Replicas=[0], ISR=[0]
  Partition 1: Leader=0, Replicas=[0], ISR=[0]
  Partition 2: Leader=0, Replicas=[0], ISR=[0]

=== Проверка существования топиков ===

  user-events: ✓ существует
  payment-events: ✓ существует
  non-existent: ✗ не существует

=== Удаление топика 'system-events' ===

Топик удален
```

---

## 📋 Пример 5: Проверка надежности доставки

Создайте файл `ReliabilityExample.java`:

```java
package com.kafka.eventlogger.examples;

import com.kafka.eventlogger.Event;
import com.kafka.eventlogger.EventProducer;
import com.kafka.eventlogger.EventConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Пример проверки надежности доставки событий
 * Сравнивает количество отправленных и полученных событий
 */
public class ReliabilityExample {
    
    private static final AtomicInteger sent = new AtomicInteger(0);
    private static final AtomicInteger received = new AtomicInteger(0);
    
    public static void main(String[] args) throws InterruptedException {
        String topicName = "reliability-test";
        
        // Создаем producer и consumer
        EventProducer producer = new EventProducer("localhost:9092", topicName);
        EventConsumer consumer = new EventConsumer("localhost:9092", topicName, "reliability-group");
        
        System.out.println("=== Проверка надежности доставки ===\n");
        
        // Запускаем consumer
        Thread consumerThread = consumer.startPollingLoopAsync(
            new EventConsumer.EventConsumerCallback() {
                @Override
                public void onEvent(Event event, ConsumerRecord<String, String> record) {
                    received.incrementAndGet();
                }
                
                @Override
                public void onError(Exception exception) {
                    System.err.printf("Ошибка consumer'а: %s%n", exception.getMessage());
                }
            },
            EventConsumer.CommitType.SYNC
        );
        
        // Даем consumer время на старт
        Thread.sleep(1000);
        
        // Отправляем тестовые события
        System.out.println("Отправка 100 событий...");
        
        for (int i = 1; i <= 100; i++) {
            Event event = new Event(
                i % 10 == 0 ? "ERROR" : "INFO",
                "TestApp",
                String.format("Тестовое событие #%d", i),
                "index=" + i
            );
            
            try {
                producer.sendSync(event);
                sent.incrementAndGet();
                
                if (i % 20 == 0) {
                    System.out.printf("  Отправлено %d событий%n", i);
                }
            } catch (Exception e) {
                System.err.printf("  Ошибка отправки события %d: %s%n", i, e.getMessage());
            }
        }
        
        System.out.println();
        
        // Даем consumer время на получение всех сообщений
        System.out.println("Ожидание получения всех событий...");
        Thread.sleep(5000);
        
        // Останавливаем consumer
        consumer.stopPolling();
        consumerThread.join();
        
        // Выводим результаты
        System.out.println("\n=== Результаты ===\n");
        System.out.printf("Отправлено (Producer):         %d событий%n", sent.get());
        System.out.printf("Получено (Consumer):          %d событий%n", received.get());
        System.out.printf("Совпадение:                   %s%n",
            sent.get() == received.get() ? "✓ ДА (100%)" : "✗ НЕТ");
        
        if (sent.get() != received.get()) {
            System.out.printf("Разница:                      %d событий%n",
                Math.abs(sent.get() - received.get()));
        }
        
        System.out.println();
        
        producer.close();
        consumer.close();
    }
}
```

---

## 📋 Пример 6: Обработка разных типов событий

Создайте файл `EventTypeHandlingExample.java`:

```java
package com.kafka.eventlogger.examples;

import com.kafka.eventlogger.Event;
import com.kafka.eventlogger.EventProducer;
import com.kafka.eventlogger.EventConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Пример обработки разных типов событий с фильтрацией и подсчетом
 */
public class EventTypeHandlingExample {
    
    private static class EventStats {
        public AtomicInteger count = new AtomicInteger(0);
        public long firstTimestamp = 0;
        public long lastTimestamp = 0;
        
        public void update(long timestamp) {
            count.incrementAndGet();
            if (firstTimestamp == 0) {
                firstTimestamp = timestamp;
            }
            lastTimestamp = timestamp;
        }
    }
    
    private static final ConcurrentHashMap<String, EventStats> stats = new ConcurrentHashMap<>();
    
    public static void main(String[] args) throws InterruptedException {
        EventProducer producer = new EventProducer("localhost:9092", "events");
        EventConsumer consumer = new EventConsumer("localhost:9092", "events", "stats-group");
        
        System.out.println("=== Обработка разных типов событий ===\n");
        
        // Запускаем consumer со статистикой
        Thread consumerThread = consumer.startPollingLoopAsync(
            new EventConsumer.EventConsumerCallback() {
                @Override
                public void onEvent(Event event, ConsumerRecord<String, String> record) {
                    String key = event.getEventType() + "_" + event.getSource();
                    stats.computeIfAbsent(key, k -> new EventStats())
                        .update(event.getTimestampMs());
                    
                    System.out.printf("[%s] %s | %s%n",
                        event.getEventType(),
                        event.getSource(),
                        event.getMessage());
                }
                
                @Override
                public void onError(Exception exception) {}
            }
        );
        
        Thread.sleep(1000); // дать consumer время на старт
        
        // Отправляем события разных типов
        System.out.println("Отправка событий...\n");
        
        String[] types = {"INFO", "WARNING", "ERROR", "DEBUG"};
        String[] sources = {"UserService", "PaymentService", "DatabaseService"};
        
        for (int i = 0; i < 12; i++) {
            Event event = new Event(
                types[i % types.length],
                sources[i % sources.length],
                String.format("Сообщение #%d", i)
            );
            
            producer.sendAsync(event);
            Thread.sleep(100);
        }
        
        Thread.sleep(3000); // дать consumer время на обработку
        
        // Выводим статистику
        System.out.println("\n=== Статистика по типам и источникам ===\n");
        
        stats.entrySet().stream()
            .sorted((e1, e2) -> e2.getValue().count.get() - e1.getValue().count.get())
            .forEach(entry -> {
                EventStats stat = entry.getValue();
                System.out.printf("%-30s: %2d событий%n", entry.getKey(), stat.count.get());
            });
        
        consumer.stopPolling();
        consumerThread.join();
        producer.close();
        consumer.close();
    }
}
```

---

## 📋 Пример 7: Multiple Consumers в одной группе

Создайте файл `MultiConsumerExample.java`:

```java
package com.kafka.eventlogger.examples;

import com.kafka.eventlogger.Event;
import com.kafka.eventlogger.EventProducer;
import com.kafka.eventlogger.EventConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Пример работы нескольких Consumer'ов в одной Consumer Group
 * Демонстрирует распределение партий между Consumer'ами
 */
public class MultiConsumerExample {
    
    public static void main(String[] args) throws InterruptedException {
        String groupId = "multi-consumer-group";
        int consumerCount = 3;
        
        System.out.println("=== Запуск нескольких Consumer'ов в одной группе ===\n");
        System.out.printf("Consumer Group: %s%n", groupId);
        System.out.printf("Количество Consumer'ов: %d%n\n", consumerCount);
        
        // Создаем несколько consumer'ов в одной группе
        EventConsumer[] consumers = new EventConsumer[consumerCount];
        Thread[] threads = new Thread[consumerCount];
        AtomicInteger[] counts = new AtomicInteger[consumerCount];
        
        for (int i = 0; i < consumerCount; i++) {
            final int consumerId = i;
            counts[i] = new AtomicInteger(0);
            
            consumers[i] = new EventConsumer("localhost:9092", "events", groupId);
            
            threads[i] = consumers[i].startPollingLoopAsync(
                new EventConsumer.EventConsumerCallback() {
                    @Override
                    public void onEvent(Event event, ConsumerRecord<String, String> record) {
                        counts[consumerId].incrementAndGet();
                        System.out.printf("[Consumer-%d] partition=%d, offset=%d: %s%n",
                            consumerId,
                            record.partition(),
                            record.offset(),
                            event.getMessage());
                    }
                    
                    @Override
                    public void onError(Exception exception) {}
                }
            );
        }
        
        // Даем время на распределение партий (rebalancing)
        System.out.println("Ожидание завершения rebalancing...\n");
        Thread.sleep(3000);
        
        // Отправляем события
        EventProducer producer = new EventProducer("localhost:9092", "events");
        
        System.out.println("Отправка 30 событий...\n");
        
        for (int i = 0; i < 30; i++) {
            Event event = new Event(
                "INFO",
                "TestService",
                String.format("Событие #%d", i)
            );
            
            producer.sendAsync(event);
            Thread.sleep(50);
        }
        
        Thread.sleep(3000); // дать consumer'ам время на обработку
        
        // Выводим статистику
        System.out.println("\n=== Статистика per Consumer ===\n");
        
        for (int i = 0; i < consumerCount; i++) {
            System.out.printf("Consumer-%d обработал: %d событий%n", i, counts[i].get());
        }
        
        System.out.println();
        int totalProcessed = 0;
        for (AtomicInteger count : counts) {
            totalProcessed += count.get();
        }
        System.out.printf("Всего обработано: %d событий%n\n", totalProcessed);
        
        // Останавливаем все consumer'ы
        for (EventConsumer consumer : consumers) {
            consumer.stopPolling();
        }
        
        for (Thread thread : threads) {
            thread.join();
        }
        
        for (EventConsumer consumer : consumers) {
            consumer.close();
        }
        
        producer.close();
    }
}
```

---

## 📋 Пример 8: Обработка ошибок при отправке

Создайте файл `ErrorHandlingExample.java`:

```java
package com.kafka.eventlogger.examples;

import com.kafka.eventlogger.Event;
import com.kafka.eventlogger.EventProducer;
import org.apache.kafka.common.errors.SerializationException;
import java.util.concurrent.ExecutionException;

/**
 * Пример обработки ошибок при отправке событий
 */
public class ErrorHandlingExample {
    
    public static void main(String[] args) {
        EventProducer producer = new EventProducer("localhost:9092", "test-events");
        
        System.out.println("=== Пример обработки ошибок ===\n");
        
        // === Обработка синхронной отправки ===
        
        System.out.println("### Синхронная отправка с обработкой ошибок\n");
        
        Event event1 = new Event("INFO", "App", "Нормальное событие");
        
        try {
            var metadata = producer.sendSync(event1);
            System.out.printf("✓ Успешно: partition=%d, offset=%d%n", 
                metadata.partition(), metadata.offset());
        } catch (ExecutionException e) {
            System.err.printf("✗ Ошибка доставки: %s%n", e.getCause().getMessage());
            // Можно повторить с другой конфигурацией или логировать
        } catch (InterruptedException e) {
            System.err.println("✗ Операция прервана");
            Thread.currentThread().interrupt();
        }
        
        System.out.println();
        
        // === Асинхронная отправка с callback обработкой ===
        
        System.out.println("### Асинхронная отправка с callback'ом\n");
        
        for (int i = 1; i <= 5; i++) {
            Event event = new Event(
                i % 2 == 0 ? "WARNING" : "INFO",
                "AsyncApp",
                String.format("Асинхронное событие #%d", i)
            );
            
            int finalI = i;
            producer.sendAsync(event, new EventProducer.EventProducerCallback() {
                @Override
                public void onSuccess(Event e, org.apache.kafka.clients.producer.RecordMetadata metadata) {
                    System.out.printf("✓ Событие %d успешно отправлено%n", finalI);
                }
                
                @Override
                public void onError(Event e, Exception exception) {
                    if (exception instanceof SerializationException) {
                        System.err.printf("✗ Событие %d: ошибка сериализации: %s%n", 
                            finalI, exception.getMessage());
                    } else {
                        System.err.printf("✗ Событие %d: ошибка доставки: %s%n", 
                            finalI, exception.getMessage());
                    }
                    
                    // Можно реализовать retry логику
                    System.err.println("  -> Можно повторить отправку позже");
                }
            });
        }
        
        try {
            Thread.sleep(2000); // дать время на асинхронную отправку
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        producer.close();
    }
}
```

---

## 🧪 Запуск примеров

```bash
# Скомпилируйте приложение
mvn clean package

# Убедитесь, что Kafka запущен
kafka-server-start.sh config/server.properties &

# Запустите основное приложение
java -jar target/simple-kafka-event-logger-1.0.0-jar-with-dependencies.jar

# В другом терминале используйте примеры
java -cp target/simple-kafka-event-logger-1.0.0-jar-with-dependencies.jar \
    com.kafka.eventlogger.examples.ProducerExample
```

---

**Используйте эти примеры для понимания различных аспектов работы Kafka!**
