# Пошаговые задания для проекта Simple Kafka Event Logger

Выполняйте задания последовательно для углубленного понимания Kafka. Каждое задание связано с конкретными главами из "Kafka: The Definitive Guide".

## 🎯 Задание 1: Понимание модели данных Event (Главы 1, 3)

**Цель**: Разобраться с моделью данных и сериализацией.

**Смежные концепции**: Глава 1 (сообщения в Kafka), Глава 3 (сериализация)

### Задачи:

1. Откройте файл `Event.java`
2. Найдите методы `toJson()`, `fromJson()`, `toBytes()`, `fromBytes()`
3. Создайте в отдельном файле простую тестовую программу:

```java
public class EventSerializationTest {
    public static void main(String[] args) {
        // Создайте событие
        Event event = new Event("INFO", "UserService", "Пользователь вошел", "userId=123");
        
        // Проверьте JSON сериализацию
        String json = event.toJson();
        System.out.println("JSON: " + json);
        
        // Проверьте десериализацию
        Event restored = Event.fromJson(json);
        System.out.println("Восстановлено: " + restored);
        
        // Сравните оригинальное и восстановленное
        System.out.println("ID совпадает? " + event.getEventId().equals(restored.getEventId()));
        System.out.println("Тип совпадает? " + event.getEventType().equals(restored.getEventType()));
    }
}
```

4. Запустите тест и убедитесь, что сериализация работает корректно

### Вопросы для размышления:

- Зачем нужна сериализация на стороне Producer?
- Почему мы используем JSON вместо Java сериализации?
- Что происходит с eventId при сериализации/десериализации?

### Ответ проверочно:
- JSON должна содержать все поля события
- Десериализованный объект должен иметь те же значение полей
- eventId должен быть сохранен при сериализации

## 🎯 Задание 2: Создание простого Producer'а (Глава 3)

**Цель**: Освоиться с отправкой сообщений в Kafka.

**Смежные концепции**: Глава 3 (Producer конфигурация), Глава 2 (bootstrap.servers)

### Задачи:

1. Создайте упрощенный Producer для testing'а:

```java
public class SimpleProducerTest {
    public static void main(String[] args) {
        String bootstrapServers = "localhost:9092";
        String topicName = "test-events";
        
        EventProducer producer = new EventProducer(bootstrapServers, topicName);
        
        try {
            // Создаем и отправляем несколько событий синхронно
            for (int i = 0; i < 5; i++) {
                Event event = new Event(
                    "INFO",
                    "TestApp",
                    String.format("Тестовое событие #%d", i),
                    "index=" + i
                );
                
                var metadata = producer.sendSync(event);
                System.out.printf("Отправлено: partition=%d, offset=%d%n",
                    metadata.partition(),
                    metadata.offset());
            }
            
            System.out.println("\nВсе события отправлены!");
            
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            producer.close();
        }
    }
}
```

2. Запустите программу с запущенным Kafka
3. Убедитесь, что все 5 событий отправлены

### Конфигурационные параметры для экспериментов:

Измените в `EventProducer.createProducerProperties()`:

```java
// Экспериментируйте с этими параметрами:

// 1. Измените acks:
props.put(ProducerConfig.ACKS_CONFIG, "1");  // Только лидер
props.put(ProducerConfig.ACKS_CONFIG, "0");  // Без подтверждения

// Результат: какие события могут быть потеряны?

// 2. Отключите retries:
props.put(ProducerConfig.RETRIES_CONFIG, 0);

// Результат: какие сообщения об ошибках вы получите?

// 3. Измените batch размер:
props.put(ProducerConfig.BATCH_SIZE_CONFIG, 1024);  // Меньше = больше запросов
```

### Вопросы для размышления:

- Какова разница в задержке между acks=0, acks=1 и acks=all?
- Что происходит, если Kafka сервер упадет?
- Зачем нужен batch.size в конфигурации?

## 🎯 Задание 3: Создание Consumer'а (Глава 4)

**Цель**: Освоиться с получением сообщений из Kafka.

**Смежные концепции**: Глава 4 (Consumer конфигурация, Consumer Groups)

### Задачи:

1. Создайте простой Consumer для testing'а:

```java
public class SimpleConsumerTest {
    public static void main(String[] args) throws InterruptedException {
        String bootstrapServers = "localhost:9092";
        String topicName = "test-events";
        String groupId = "test-group";
        
        EventConsumer consumer = new EventConsumer(bootstrapServers, topicName, groupId);
        
        // Запустим consumer в отдельном потоке на 30 секунд
        Thread consumerThread = consumer.startPollingLoopAsync(
            new EventConsumer.EventConsumerCallback() {
                @Override
                public void onEvent(Event event, ConsumerRecord<String, String> record) {
                    System.out.printf("[Partition %d, Offset %d] %s%n",
                        record.partition(),
                        record.offset(),
                        event.toDisplayString());
                }
                
                @Override
                public void onError(Exception exception) {
                    System.err.println("Ошибка: " + exception.getMessage());
                }
            }
        );
        
        // Жди 30 секунд, потом остановка
        Thread.sleep(30000);
        
        consumer.stopPolling();
        consumerThread.join();
        consumer.close();
    }
}
```

2. Запустите это рядом с Producer'ом (или сначала Producer, потом Consumer)
3. Убедитесь, что Consumer получает все сообщения

### Экспериментируйте с Consumer конфигурацией:

```java
// В EventConsumer.createConsumerProperties():

// 1. Измените auto.offset.reset:
props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");  // Только новые сообщения
props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // Все, начиная с начала

// 2. Отключите auto.commit:
props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);

// 3. Измените max.poll.records:
props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10);  // Меньше за раз
```

### Вопросы для размышления:

- Что происходит, если Consumer упадет до сохранения offset?
- Почему важен group.id?
- Какова разница между enable.auto.commit=true и false?

## 🎯 Задание 4: Конфигурирование надежности Producer'а (Глава 7)

**Цель**: Понять конфигурацию надежности доставки.

**Смежные концепции**: Глава 7 (Reliable Data Delivery)

### Задачи:

1. Создайте 3 версии Producer с разными конфигурациями надежности:

```java
public class ReliabilityTest {
    public static void main(String[] args) {
        testReliability("LEAST_RELIABLE");    // acks=0, retries=0
        testReliability("BALANCED");          // acks=1, retries=3
        testReliability("MOST_RELIABLE");     // acks=all, retries=max
    }
    
    private static void testReliability(String mode) {
        // Создайте Producer с конфигурацией в зависимости от mode
        // Отправьте 100 событий и замерьте время
        // Выведите результаты
    }
}
```

2. Сравните время отправки и надежность для каждой конфигурации

### Конфигурации:

**Mode 1: LEAST_RELIABLE**
```
acks=0, retries=0
⚠ ОПАСНО: сообщения могут быть потеряны!
Используется только для некритичных данных (logs, analytics)
```

**Mode 2: BALANCED** (рекомендуется)
```
acks=1, retries=3
✓ Хороший баланс между надежностью и производительностью
```

**Mode 3: MOST_RELIABLE**
```
acks=all, retries=Integer.MAX_VALUE
✓ Гарантирует доставку, но медленнее
Используется для критичных данных (финансовые операции)
```

### Вопросы для размышления:

- Какой уровень надежности нужен для вашего приложения?
- Чем acks=all отличается от acks=1?
- Почему retries важны при сетевых сбоях?
- Какова цена надежности в перфомансе?

## 🎯 Задание 5: Управление offsets в Consumer'е (Глава 4, 7)

**Цель**: Понять управление offsets и точку восстановления.

**Смежные концепции**: Глава 4 (Commits), Глава 7 (Reliability)

### Задачи:

1. Сравните разные типы commits:

```java
public class OffsetManagementTest {
    public static void main(String[] args) throws InterruptedException {
        testCommitType(EventConsumer.CommitType.SYNC);   // Синхронный
        testCommitType(EventConsumer.CommitType.ASYNC);  // Асинхронный
        testCommitType(EventConsumer.CommitType.MANUAL); // Ручной
    }
    
    private static void testCommitType(EventConsumer.CommitType type) 
            throws InterruptedException {
        String groupId = "offset-test-" + type.name().toLowerCase();
        EventConsumer consumer = new EventConsumer("localhost:9092", "test-events", groupId);
        
        // Запустите consumer с указанным CommitType
        // Выведите текущие offsets до и после обработки
        consumer.printCurrentOffsets();
        // ...
    }
}
```

2. Экспериментируйте с остановкой Consumer:
   - Остановите Consumer середине обработки
   - Перезапустите его с тем же group.id
   - Наблюдайте, с какого offset он возобновляет обработку

### Важные концепции:

- **Синхронный commit (SYNC)**: гарантирует, что offset сохранен перед продолжением
- **Асинхронный commit (ASYNC)**: позволяет обрабатывать дальше без ожидания
- **Ручной commit (MANUAL)**: приложение решает, когда коммитить

### Вопросы для размышления:

- Что случится, если Consumer упадет между обработкой и commitSync?
- Почему commitAsync может привести к потере данных?
- Когда нужна ручное управление offsets?

## 🎯 Задание 6: Создание топика с AdminClient (Глава 5)

**Цель**: Программно управлять Kafka топиками.

**Смежные концепции**: Глава 5 (AdminClient API)

### Задачи:

1. Создайте программу для управления топиками:

```java
public class AdminClientTest {
    public static void main(String[] args) {
        try (KafkaAdminManager admin = new KafkaAdminManager("localhost:9092")) {
            
            // 1. Создание топика
            System.out.println("=== Создание топика ===");
            admin.createTopic("my-topic", 5, (short) 1);
            
            // 2. Проверка существования
            System.out.println("=== Проверка существования ===");
            boolean exists = admin.topicExists("my-topic");
            System.out.println("my-topic существует? " + exists);
            
            // 3. Список всех топиков
            System.out.println("=== Список топиков ===");
            admin.listTopics().forEach(System.out::println);
            
            // 4. Информация о топике
            System.out.println("=== Информация о топике ===");
            var info = admin.describeTopicInfo("my-topic");
            info.ifPresent(System.out::println);
            
            // 5. Удаление топика
            System.out.println("=== Удаление топика ===");
            admin.deleteTopic("my-topic");
            
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
```

2. Экспериментируйте с созданием топиков с разным количеством партий

### Конфигурация топика:

```java
// Попробуйте разные конфигурации:

// Мало партий (1 partition):
admin.createTopic("low-parallelism", 1, (short) 1);

// Много партий (10 partitions):
admin.createTopic("high-parallelism", 10, (short) 1);

// С репликацией (требует 3+ брокеров):
admin.createTopic("replicated", 3, (short) 3);
```

### Вопросы для размышления:

- Как выбрать количество партий для нового топика?
- Чем больше партий = больше параллелизма, но больше лидеров для manage?
- Какие операции требуют AdminClient вместо Producer/Consumer?

## 🎯 Задание 7: Изучение партиций и балансировки (Глава 6)

**Цель**: Понять, как данные распределяются по партициям.

**Смежные концепции**: Глава 6 (Partitions, Leaders, Replicas)

### Задачи:

1. Создайте программу для наблюдения распределения данных по партициям:

```java
public class PartitioningTest {
    public static void main(String[] args) throws InterruptedException {
        String bootstrapServers = "localhost:9092";
        String topicName = "partitioning-test";
        
        try (KafkaAdminManager admin = new KafkaAdminManager(bootstrapServers)) {
            // Создайте топик с 3 партиями
            admin.createTopic(topicName, 3, (short) 1);
            
            EventProducer producer = new EventProducer(bootstrapServers, topicName);
            
            // Отправляйте события с разными ключами и наблюдайте распределение
            String[] sources = {"ServiceA", "ServiceB", "ServiceC", "ServiceA", "ServiceB"};
            int[] partitionCounts = new int[3];
            
            for (int i = 0; i < 300; i++) {
                String source = sources[i % sources.length];
                Event event = new Event("INFO", source, "Тестовое событие", "index=" + i);
                
                var metadata = producer.sendSync(event);
                partitionCounts[metadata.partition()]++;
            }
            
            // Выведите результаты распределения
            System.out.println("\nРаспределение по партициям:");
            for (int i = 0; i < 3; i++) {
                System.out.printf("Partition %d: %d событий%n", i, partitionCounts[i]);
            }
            
            producer.close();
        }
    }
}
```

2. Эксперимент: используйте разные стратегии ключей

### Наблюдения:

- Все события с одинаковым ключом идут в одну партицию
- События без ключа распределяются round-robin между партициями
- Одна партия = линейный порядок, несколько партий = параллелизм

### Вопросы для размышления:

- Почему события с одинаковым ключом идут в одну партию?
- Что такое партиция и зачем их несколько?
- Как понять, в какую партию пойдет сообщение?

## 🎯 Задание 8: Мониторинг и проверка надежности (Все главы)

**Цель**: Убедиться, что все события доставлены.

**Смежные концепции**: Глава 7 (Monitoring reliability)

### Задачи:

1. Создайте программу для проверки:

```java
public class ReliabilityMonitoringTest {
    private static AtomicInteger sent = new AtomicInteger(0);
    private static AtomicInteger received = new AtomicInteger(0);
    
    public static void main(String[] args) throws InterruptedException {
        EventProducer producer = new EventProducer("localhost:9092", "monitoring-test");
        EventConsumer consumer = new EventConsumer("localhost:9092", "monitoring-test", "monitor-group");
        
        // Запустите consumer
        Thread consumerThread = consumer.startPollingLoopAsync(
            new EventConsumer.EventConsumerCallback() {
                @Override
                public void onEvent(Event event, ConsumerRecord<String, String> record) {
                    received.incrementAndGet();
                }
                
                @Override
                public void onError(Exception exception) {}
            }
        );
        
        Thread.sleep(1000); // дать consumer время на старт
        
        // Отправьте события и считайте
        for (int i = 0; i < 1000; i++) {
            Event event = new Event("INFO", "MonitorApp", "Event #" + i);
            producer.sendSync(event);
            sent.incrementAndGet();
        }
        
        Thread.sleep(5000); // дать consumer время на получение
        
        consumer.stopPolling();
        
        System.out.printf("Отправлено: %d%n", sent.get());
        System.out.printf("Получено: %d%n", received.get());
        System.out.printf("Совпадают? %s%n", sent.get() == received.get());
        
        producer.close();
        consumer.close();
    }
}
```

2. Запустите с разными конфигурациями надежности

### Ожидается:

- С acks=all: все события должны быть доставлены
- С acks=1: может быть потеря при сбое лидера
- С acks=0: возможна потеря при любом сбое

## 🎯 Задание 9: Consumer Groups и Rebalancing (Глава 4)

**Цель**: Понять, как несколько потребителей работают с одной группой.

**Смежные концепции**: Глава 4 (Consumer Groups, Rebalancing)

### Задачи:

1. Создайте 2-3 Consumer'а с одинаковым group.id:

```java
public class ConsumerGroupTest {
    public static void main(String[] args) throws InterruptedException {
        EventConsumer consumer1 = new EventConsumer("localhost:9092", "group-test", "my-group");
        EventConsumer consumer2 = new EventConsumer("localhost:9092", "group-test", "my-group");
        
        // Запустите обоих
        Thread t1 = consumer1.startPollingLoopAsync(createHandler("Consumer1"));
        Thread t2 = consumer2.startPollingLoopAsync(createHandler("Consumer2"));
        
        // Теперь отправляйте события и наблюдайте распределение
        EventProducer producer = new EventProducer("localhost:9092", "group-test");
        for (int i = 0; i < 100; i++) {
            producer.sendSync(new Event("INFO", "App", "Event #" + i));
            Thread.sleep(100);
        }
        
        // Наблюдайте, как партии распределены между consumer'ами
    }
    
    private static EventConsumer.EventConsumerCallback createHandler(String name) {
        return new EventConsumer.EventConsumerCallback() {
            @Override
            public void onEvent(Event event, ConsumerRecord<String, String> record) {
                System.out.printf("%s обработал event из partition %d%n", name, record.partition());
            }
            
            @Override
            public void onError(Exception exception) {}
        };
    }
}
```

2. Попробуйте добавить/удалить consumer во время работы
3. Наблюдайте rebalancing

### Ожидается:

- Партии должны быть распределены между consumer'ами
- При добавлении нового consumer'а - rebalancing
- Каждая партия обрабатывается только одним consumer'ом

## 🎯 Задание 10: Расширение приложения (Все главы)

**Цель**: Применить все полученные знания для создания расширенной функциональности.

### Выберите одно или несколько расширений:

### Расширение 1: Event Filtering

Добавьте отдельного consumer'а, который обрабатывает только ERROR события:

```java
// Создайте consumer с фильтром
EventConsumer errorConsumer = new EventConsumer(..., "error-consumer-group");
errorConsumer.startPollingLoopAsync(
    new EventConsumer.EventConsumerCallback() {
        @Override
        public void onEvent(Event event, ConsumerRecord<String, String> record) {
            if ("ERROR".equals(event.getEventType())) {
                // Отправьте в отдельную систему или БД
                System.err.println("🚨 " + event.getMessage());
            }
        }
        
        @Override
        public void onError(Exception exception) {}
    }
);
```

### Расширение 2: Event Aggregation

Подсчитывайте события по типам каждые 5 секунд:

```java
private static Map<String, Integer> eventCounts = new ConcurrentHashMap<>();

// В consumer callback:
eventCounts.merge(event.getEventType(), 1, Integer::sum);

// Каждые 5 сек выводите статистику:
ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
scheduler.scheduleAtFixedRate(() -> {
    System.out.println("Статистика: " + eventCounts);
    eventCounts.clear();
}, 5, 5, TimeUnit.SECONDS);
```

### Расширение 3: Database Integration

Сохраняйте события в SQL БД:

```java
@Override
public void onEvent(Event event, ConsumerRecord<String, String> record) {
    // Используйте JDBC или JPA для сохранения
    // INSERT INTO events VALUES (eventId, timestampMs, eventType, ...)
}
```

### Расширение 4: Multiple Topics

Используйте разные топики для разных типов событий:

```java
EventProducer userEvents = new EventProducer("localhost:9092", "user-events");
EventProducer paymentEvents = new EventProducer("localhost:9092", "payment-events");

// Отправляйте в разные топики в зависимости от источника
if ("UserService".equals(event.getSource())) {
    userEvents.sendAsync(event);
} else if ("PaymentService".equals(event.getSource())) {
    paymentEvents.sendAsync(event);
}
```

---

**Завершив все 10 заданий, вы глубоко разберетесь во всех концепциях Apache Kafka!**
