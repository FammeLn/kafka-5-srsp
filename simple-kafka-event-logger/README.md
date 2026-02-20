# Simple Kafka Event Logger - Учебный проект на основе "Kafka: The Definitive Guide"

> Этот проект предназначен для углубленного изучения Apache Kafka на основе первых 7 глав книги "Kafka: The Definitive Guide: Real-Time Data and Stream Processing at Scale" (второе издание) от Гвен Шапира, Тода Палино, Раджини Сивараме и Крита Петти.

## 📚 Обзор проекта

**Simple Kafka Event Logger** - это консольное приложение на Java, которое демонстрирует использование Kafka для логирования и обработки событий в реальном времени. Приложение позволяет:

1. **Отправлять события** через интерактивный интерфейс командной строки
2. **Получать события** из топика Kafka в параллельном потоке
3. **Управлять топиками** программно через AdminClient API
4. **Конфигурировать надежность** доставки сообщений
5. **Понимать внутреннее устройство** Kafka (партиции, лидеры, ISR)

## 🎯 Цели обучения

После выполнения этого проекта вы поймете:

### Глава 1: Meet Kafka - Введение в Kafka
- ✅ Концепции publish/subscribe систем и их использование
- ✅ Основные компоненты Kafka: topics, partitions, producers, consumers, brokers
- ✅ Как Kafka обеспечивает масштабируемость и надежность
- ✅ Use cases и história создания Kafka

### Глава 2: Installing Kafka - Установка и конфигурация
- ✅ Структура конфигурации брокеров Kafka (bootstrap.servers)
- ✅ Важные конфигурационные параметры produkční среды
- ✅ Выбор оборудования и облачные рассмотрения

### Глава 3: Kafka Producers - Отправка сообщений
- ✅ Создание и конфигурация Producer'а
- ✅ Синхронная и асинхронная отправка сообщений
- ✅ Ключи и сериализация данных
- ✅ Конфигурация надежности: acks, retries, batching
- ✅ Обработка ошибок и колбэк'и

### Глава 4: Kafka Consumers - Получение сообщений
- ✅ Создание и конфигурация Consumer'а
- ✅ Consumer Groups и их роль в балансировке нагрузки
- ✅ Poll loop - основной цикл получения данных
- ✅ Управление offsets'ами: auto.commit, manual commits
- ✅ Heartbeats и Rebalancing
- ✅ Десериализация данных

### Глава 5: Managing Apache Kafka Programmatically - Управление Kafka
- ✅ AdminClient API для создания/удаления топиков
- ✅ Управление конфигурацией топиков
- ✅ Просмотр метаданных кластера
- ✅ Работа с consumer группами

### Глава 6: Kafka Internals - Внутреннее устройство
- ✅ Архитектура кластера и роль controller'а
- ✅ Партиции и их распределение между брокерами
- ✅ Репликация и механизм ISR (in-sync replicas)
- ✅ Лидер партии и фолловеры
- ✅ Физическое хранилище сообщений

### Глава 7: Reliable Data Delivery - Надежная доставка
- ✅ Гарантии надежности: at-most-once, at-least-once, exactly-once
- ✅ Конфигурация надежности на стороне producer'а (acks=all)
- ✅ Конфигурация надежности на стороне consumer'а (offsets management)
- ✅ Мониторинг и проверка надежности

## 📂 Структура проекта

```
simple-kafka-event-logger/
├── pom.xml                          # Maven конфигурация с зависимостями
├── src/main/java/com/kafka/eventlogger/
│   ├── Event.java                   # Модель данных события
│   ├── EventProducer.java           # Producer для отправки событий
│   ├── EventConsumer.java           # Consumer для получения событий
│   ├── KafkaAdminManager.java       # AdminClient для управления топиками
│   └── EventLoggerApplication.java  # Главное приложение
├── docs/
│   ├── TASKS.md                     # Пошаговые задания
│   ├── QUIZ.md                      # Вопросы для самотестирования
│   ├── EXAMPLES.md                  # Примеры использования
│   └── INTERNALS.md                 # Объяснение внутреннего устройства
└── README.md                        # Этот файл
```

## 🚀 Быстрый старт

### Предусловия
- Java 11 или выше
- Maven 3.6+ 
- Apache Kafka 3.5.0 (установлен локально)
- ZooKeeper (если используется с Kafka < 4.0)

### 1. Установка и запуск Kafka

```bash
# Скачайте и распакуйте Kafka
cd /opt
tar -xzf kafka_2.13-3.5.0.tgz
cd kafka_2.13-3.5.0

# Запустите ZooKeeper (если требуется)
bin/zookeeper-server-start.sh config/zookeeper.properties &

# Запустите Kafka broker
bin/kafka-server-start.sh config/server.properties &
```

### 2. Сборка проекта

```bash
cd simple-kafka-event-logger
mvn clean package
```

### 3. Запуск приложения

```bash
mvn exec:java -Dexec.mainClass="com.kafka.eventlogger.EventLoggerApplication"
```

Или запуск через JAR:
```bash
java -jar target/simple-kafka-event-logger-1.0.0-jar-with-dependencies.jar
```

### 4. Использование приложения

После запуска приложение выведет:
```
=== Запуск EventLoggerApplication ===
Kafka Bootstrap Servers: localhost:9092
Topic: events
Информация о топике:
  Topic: events (partitions: 3)
  Partition 0: Leader=0, Replicas=[0], ISR=[0]
  Partition 1: Leader=0, Replicas=[0], ISR=[0]
  Partition 2: Leader=0, Replicas=[0], ISR=[0]

Введите события в формате: type|source|message[|metadata]
```

Затем вы можете отправлять события:
```
INFO|UserService|Пользователь вошел|userId=123
ERROR|PaymentService|Ошибка платежа|orderId=456
help
exit
```

## 📝 Основные классы

### Event.java
Представляет событие в системе с полями:
- `eventId`: уникальный идентификатор
- `timestampMs`: время события в миллисекундах
- `eventType`: тип события (INFO, WARNING, ERROR, DEBUG)
- `source`: источник события (компонент системы)
- `message`: текст сообщения
- `metadata`: дополнительные данные

Содержит методы сериализации (JSON) и десериализации.

**Связь с Главами:**
- Глава 3: сериализация при отправке в Producer
- Глава 4: десериализация при получении в Consumer

### EventProducer.java
Отправляет события в Kafka топик с конфигурацией:

| Конфигурация | Значение | Глава | Назначение |
|-------------|---------|-------|-----------|
| `acks` | all | 3, 7 | Ждать подтверждения от всех ISR |
| `retries` | 3 | 3, 7 | Повторять при ошибке |
| `max.in.flight.requests.per.connection` | 1 | 3 | Сохранять порядок сообщений |
| `linger.ms` | 10 | 3 | Батчинг для оптимизации |
| `compression.type` | snappy | 3 | Сжатие данных |

**Методы:**
- `sendSync(Event)`: синхронная отправка (блокирует до завершения)
- `sendAsync(Event, callback)`: асинхронная отправка с колбэком
- `close()`: закрытие и освобождение ресурсов

**Связь с Главами:**
- Глава 3: создание, конфигурация, синхронная/асинхронная отправка
- Глава 7: конфигурация надежности (acks=all, retries)

### EventConsumer.java
Получает события из Kafka топика с конфигурацией:

| Конфигурация | Значение | Глава | Назначение |
|-------------|---------|-------|-----------|
| `group.id` | event-logger-group | 4 | ID группы потребителей |
| `enable.auto.commit` | false | 4, 7 | Ручное управление offsets |
| `auto.offset.reset` | earliest | 4 | Начать с начала при отсутствии offset |
| `max.poll.records` | 100 | 4 | Батчинг при получении |
| `isolation.level` | read_committed | 7 | Видеть только завершенные транзакции |

**Методы:**
- `startPollingLoop(callback, commitType)`: блокирующий poll loop
- `startPollingLoopAsync(callback, commitType)`: poll loop в отдельном потоке
- `stopPolling()`: остановка poll loop'а
- `close()`: закрытие consumer'а

**Связь с Главами:**
- Глава 4: создание, конфигурация, poll loop, commits
- Глава 7: конфигурация надежности (manual commits)

### KafkaAdminManager.java
Управляет Kafka кластером программно:

**Методы:**
- `createTopic(name, partitions, replicationFactor)`: создать топик
- `topicExists(name)`: проверить существование
- `descripstopicInfo(name)`: получить информацию о топике (партии, лидеры, ISR)
- `listTopics()`: список всех топиков
- `deleteTopic(name)`: удалить топик

**Связь с Главами:**
- Глава 5: AdminClient API для управления Kafka
- Глава 6: понимание структуры партиций и репликации

### EventLoggerApplication.java
Главное приложение, которое:
1. Инициализирует AdminClient и создает топик
2. Запускает Consumer в отдельном потоке with poll loop (Глава 4)
3. Читает события из консоли и отправляет их через Producer (Глава 3)
4. Выводит полученные события в консоль
5. Управляет жизненным циклом всех компонентов

## 🎯 Пошаговые задания (8-10 задач)

Для полного понимания всех концепций, выполните задания в `docs/TASKS.md`:

1. **Задание 1**: Изучение структуры Event.java и сериализации (Глава 1, 3)
2. **Задание 2**: Создание простого Producer'а и отправка событий (Глава 3)
3. **Задание 3**: Создание Consumer'а и получение событий (Глава 4)
4. **Задание 4**: Конфигурова надежности Producer'а (Глава 7)
5. **Задание 5**: Управление offsets в Consumer'е (Глава 4, 7)
6. **Задание 6**: Создание топика programmaticly с AdminClient (Глава 5)
7. **Задание 7**: Изучение партиций и балансировки нагрузки (Глава 6)
8. **Задание 8**: Мониторинг и надежность (Все главы)
9. **Задание 9**: Consumer Groups и Rebalancing (Глава 4)
10. **Задание 10**: Расширение приложения с новыми функциями (Все главы)

## 📊 Примеры использования

### Пример 1: Отправка события из консоли

```
Введите события в формате: type|source|message[|metadata]
INFO|UserService|Пользователь вошел|userId=123
✓ Событие отправлено [partition=1, offset=42]
📨 Получено: [14:32:45.123] INFO     | UserService | Пользователь вошел | userId=123
```

### Пример 2: Обработка ошибок

```
ERROR|PaymentService|Ошибка платежа|orderId=456
✓ Событие отправлено [partition=0, offset=43]
📨 Получено: [14:33:10.456] ERROR    | PaymentService | Ошибка платежа | orderId=456
```

### Пример 3: Статистика

```
stats
Статистика: Отправлено=5, Получено=5
```

## 🔍 Понимание Internals (Глава 6)

При запуске приложения выводится информация о топике:
```
Информация о топике:
  Topic: events (partitions: 3)
  Partition 0: Leader=0, Replicas=[0], ISR=[0]
  Partition 1: Leader=0, Replicas=[0], ISR=[0]
  Partition 2: Leader=0, Replicas=[0], ISR=[0]
```

**Что это значит:**
- **3 партии**: данные разделены на 3 части для параллельной обработки
- **Leader=0**: брокер 0 является лидером каждой партии
- **Replicas=[0]**: все реплики находятся на брокере 0
- **ISR=[0]**: in-sync replicas - какие реплики синхронизированы с лидером

Для одного брокера все партии лидируются одним брокером. В многоброкерной системе лидеры распределены.

## 🧪 Самотестирование

### Вопросы для проверки понимания

Ответьте на вопросы в `docs/QUIZ.md` для проверки своего понимания:
- Что происходит при acks=all в Producer?
- Какова разница между enable.auto.commit=true и false?
- Что такое rebalancing в Consumer Group?
- Как Kafka обеспечивает надежность при сбое брокера?
- И многое другое...

## ⚙️ Конфигурация для различных сценариев

### Сценарий 1: Максимальная надежность (Глава 7)

```java
// Producer конфиг
acks=all
retries=Integer.MAX_VALUE
max.in.flight.requests.per.connection=1
min.insync.replicas=2

// Consumer конфиг
enable.auto.commit=false
isolation.level=read_committed
// вручную вызывать commitSync()
```

### Сценарий 2: Максимальная производительность

```java
// Producer конфиг
acks=1
retries=0
linger.ms=100
batch.size=32768
compression.type=snappy

// Consumer конфиг
enable.auto.commit=true
auto.commit.interval.ms=1000
max.poll.records=500
```

### Сценарий 3: Баланс между надежностью и производительностью (по умолчанию)

```java
// Producer конфиг
acks=all
retries=3
linger.ms=10
batch.size=16384

// Consumer конфиг
enable.auto.commit=false  // ручной контроль
max.poll.records=100
```

## 🔧 Модификация и расширение

### Идеи для расширения приложения:

1. **Добавить несколько Consumer Groups**
   - Запустите 2-3 потока consumer'а с разными group.id
   - Наблюдайте, как партии распределяются (rebalancing)

2. **Добавить фильтрацию событий**
   - Consumer обрабатывает только события определенного типа (ERROR)
   - Используйте Kafka Streams для более сложной обработки

3. **Добавить аналитику**
   - Считайте события по типам
   - Выводите статистику каждые N секунд

4. **Добавить Kafka Transactions**
   - Используйте transactions для exactly-once semantics
   - Примеры в примечаниях кода

5. **Интеграция с базой данных**
   - Сохраняйте события в SQL БД (PostgreSQL, MySQL)
   - Consumer пишет в БД вместо вывода в консоль

6. **Добавить веб-интерфейс**
   - Spring Boot приложение с веб-UI
   - Real-time dashboards с метриками Kafka

7. **Мониторинг и алерты**
   - Интеграция с Prometheus/Grafana
   - Отслеживание лага consumer'а (consumer lag)

8. **Schema Registry**
   - Используйте Avro или Protobuf вместо JSON
   - Добавьте Apache Schema Registry для управления схемами

## 📚 Связь с главами книги

| Компонент | Глава 1 | Глава 2 | Глава 3 | Глава 4 | Глава 5 | Глава 6 | Глава 7 |
|-----------|--------|--------|--------|--------|--------|--------|--------|
| Event | ✓ | | ✓ | ✓ | | | |
| EventProducer | ✓ | ✓ | ✓ | | | | ✓ |
| EventConsumer | ✓ | ✓ | | ✓ | | | ✓ |
| KafkaAdminManager | | | | | ✓ | ✓ | |
| Reliability | ✓ | | ✓ | ✓ | | ✓ | ✓ |
| Internals | | | | | | ✓ | |

## 🐛 Решение общих проблем

### Ошибка: "Unable to connect to broker"
- Проверьте, что Kafka запущен на localhost:9092
- Убедитесь в правильности bootstrap.servers

### Ошибка: "Topic not found"
- AdminClient автоматически создает топик при первом запуске
- Проверьте логи для наличия ошибок создания

### Consumer не получает сообщения
- Убедитесь, что Producer отправил сообщения
- Проверьте consumer.poll() таймауты
- Убедитесь в правильности consumer group id

## 📖 Дополнительные ресурсы

- **Официальная документация Kafka**: https://kafka.apache.org/documentation/
- **Apache Kafka GitHub**: https://github.com/apache/kafka
- **Kafka Java Client API**: https://kafka.apache.org/36/javadoc/
- **Книга**: Gwen Shapira, Todd Palino, Rajini Sivaram, Krit Petty. "Kafka: The Definitive Guide"

## 📄 Лицензия

Этот проект создан в образовательных целях на основе концепций из "Kafka: The Definitive Guide".

## ✍️ Автор

Создано как учебный проект SRSP (Stream Real-time System Patterns) для изучения Apache Kafka.

---

**Начните с проекта и изучите Kafka от основ до продвинутых концепций!** 🚀
