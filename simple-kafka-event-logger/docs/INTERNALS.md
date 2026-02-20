# Kafka Internals - Понимание внутреннего устройства (Глава 6)

Этот документ объясняет, как работает Kafka под капотом, на основе примеров из проекта Simple Kafka Event Logger.

---

## 🏗️ Архитектура Kafka кластера

```
┌─────────────────────────────────────┤ KAFKA CLUSTER ├─────────────────────────────────────┐
│                                                                                             │
│  ┌─ Broker 0 (Leader)  ┌─ Broker 1 (Follower) ┌─ Broker 2 (Follower)                     │
│  │                     │                       │                                          │
│  │ ┌───────────────┐   │ ┌───────────────┐    │ ┌───────────────┐                         │
│  │ │ Partition 0   │   │ │ Partition 0  │    │ │ Partition 0   │                         │
│  │ │ (Leader)      │   │ │ (Replica)    │    │ │ (Replica)     │                         │
│  │ │ Offset: 0-99  │──replicate──│ Offset: 0-99│──replicate──│ Offset: 0-99│              │
│  │ └───────────────┘   │ └───────────────┘    │ └───────────────┘                         │
│  │                     │                       │                                          │
│  │ ┌───────────────┐   │ ┌───────────────┐    │ ┌───────────────┐                         │
│  │ │ Partition 1   │   │ │ Partition 1  │    │ │ Partition 1   │                         │
│  │ │ (Replica)     │   │ │ (Leader)     │    │ │ (Replica)     │                         │
│  │ │ Offset: 0-75  │   │ │ (Leader)     │    │ │ Offset: 0-75  │                         │
│  │ └───────────────┘   │ └───────────────┘    │ └───────────────┘                         │
│  │                     │       ▲               │                                          │
│  │ ┌───────────────┐   │       │               │ ┌───────────────┐                         │
│  │ │ Partition 2   │   │       └───────────────→ │ Partition 2   │                         │
│  │ │ (Replica)     │   │  (Broker 1 is dead)  │ │ (Leader)      │   Rebalancing           │
│  │ │ Offset: 0-120 │   │                       │ │ Offset: 0-120 │   происходит             │
│  │ └───────────────┘   │ ┌───────────────┐    │ └───────────────┘                         │
│  │                     │ │ Partition 2  │    │                                          │
│  │ Topic: "events"     │ │ (Replica)    │    │ Topic: "events"                           │
│  │ Replication Factor: 3│ │ Offset: 0-120│   │  RF: 3, Partitions: 3                     │
│  │                     │ └───────────────┘    │                                          │
│  └─────────────────────└───────────────────────└──────────────────────────────────────────┘
                ▲                       ▲                       ▲
                │                       │                       │
         Producer writes          Replica fetch            Replica fetch
         (to all ISR)             heartbeat               heartbeat
                │                       │                       │
```

---

## 📥 Topic и Partitions

### Что такое Topic?
Topic - это категория или канал, в который Producer отправляет сообщения и из которого Consumer получает.

### Что такое Partition?
Partition - это разделение (шард) topic'а для:
- **Масштабируемости**: несколько Consumer'ов могут параллельно получать из разных партий
- **Надежности**: репликация над несколькими партиями
- **Упорядочения**: гарантия порядка в одной партии

### Пример из проекта

Когда мы создаем топик:
```java
admin.createTopic("events", 3, (short) 1);
```

Результат:
```
Topic: events (partitions: 3)
  Partition 0: Leader=0, Replicas=[0], ISR=[0]
  Partition 1: Leader=0, Replicas=[0], ISR=[0]
  Partition 2: Leader=0, Replicas=[0], ISR=[0]
```

Это означает:
- **3 партии** (0, 1, 2) для параллельной обработки
- **Leader=0**: брокер 0 управляет всеми партиями (для одного брокера)
- **Replicas=[0]**: только 1 копия (replication factor = 1)
- **ISR=[0]**: in-sync replicas = [0] (синхронизирована с лидером)

---

## 🔑 Распределение по партициям (Partitioning)

### Как определяется целевая партия?

```
Partition = hash(key) % number_of_partitions
```

### Стратегии ключей

#### 1. С ключом (Key-based Partitioning)
```java
Event event = new Event("INFO", "UserService", "Пользователь вошел", "userId=123");
String key = event.getSource(); // = "UserService"

// hash("UserService") % 3 = 2
// Событие идет в Partition 2
```

**Преимущества:**
- Все события одного источника в одной партии
- Гарантия порядка для одного ключа
- Позволяет нескольким Consumer'ам параллельно обрабатывать события

#### 2. Без ключа (Round-Robin Partitioning)
```java
Event event = new Event(...);
// key = null

// Событие распределяется round-robin: 0, 1, 2, 0, 1, 2, ...
```

**Преимущества:**
- Равномерное распределение нагрузки
- Каждое событие может идти в любую партию

### Пример распределения

Если мы отправляем 6 событий:

```
Event 1: source="ServiceA" → hash mod 3 = 0 → Partition 0
Event 2: source="ServiceB" → hash mod 3 = 1 → Partition 1
Event 3: source="ServiceC" → hash mod 3 = 2 → Partition 2
Event 4: source="ServiceA" → hash mod 3 = 0 → Partition 0
Event 5: source="ServiceB" → hash mod 3 = 1 → Partition 1
Event 6: source="ServiceC" → hash mod 3 = 2 → Partition 2

Результат:
Partition 0: [Event1(offset=0), Event4(offset=1)] ← 2 события, ServiceA
Partition 1: [Event2(offset=0), Event5(offset=1)] ← 2 события, ServiceB
Partition 2: [Event3(offset=0), Event6(offset=1)] ← 2 события, ServiceC
```

**Порядок в Partition 0**: Event1 → Event4 (гарантирован!)

---

## 🔄 Репликация (Replication)

### Зачем нужна репликация?

Репликация обеспечивает:
- **Надежность**: если одна копия потеряется, остаются другие
- **Доступность**: если лидер упадет, фолловер может стать новым лидером
- **Отказоустойчивость**: система продолжает работать при сбое одного брокера

### Архитектура репликации

```
Leader (Broker 0)              Follower (Broker 1)          Follower (Broker 2)
┌──────────────────┐           ┌──────────────────┐        ┌──────────────────┐
│ Partition 0      │           │ Partition 0      │        │ Partition 0      │
│ Offset: 0, 1, 2  │──fetch────│ Offset: 0, 1, 2  │──fetch─│ Offset: 0, 1, 2  │
│ (ISR)            │           │ (ISR)            │        │ (ISR)            │
│                  │           │                  │        │                  │
│ Ack from ISR     │           │ Heartbeat ──────────────────→ Heartbeat       │
│ acks=all         │           │                  │        │                  │
└──────────────────┘           └──────────────────┘        └──────────────────┘
       ▲                               ▲                          ▲
       │                               │                          │
   Producer                        Fetch logs                  Fetch logs
   writes to                       continuously                continuously
   ALL ISR                         (реплика отстает,           (реплика
                                   может быть                  синхронна)
                                   исключена из ISR)
```

### In-Sync Replicas (ISR)

ISR - это набор реплик, которые **не отстают** от лидера.

**Условие попадания в ISR:**
- Репликация лага < `replica.lag.time.max.ms`
- Репликация получила все события лидера

**Исключение из ISR:**
- Если репликация не отправляет fetch запросы (зависнул)
- Если репликация отстает на слишком много сообщений

### acks конфигурация и репликация

```java
// acks=0: Producer не ждет подтверждения
producer.send(record);  // сразу возвращает

// acks=1: Producer ждет только лидера
Producer → Broker 0 (Leader) → ACK

// acks=all: Producer ждет ВСЕ ISR
Producer → Broker 0 (Leader) → replicate to all ISR → ACK
```

---

## 📍 Offset (смещение)

### Что такое offset?

Offset - это индекс сообщения в partition'е. Он позволяет:
- Отслеживать позицию Consumer'а
- Восстанавливаться после сбоя
- Воспроизвести обработанные сообщения

### Физическое хранилище

```
Partition 0 log файл (на диске):
┌─────────────────────────────────────────────────────┐
│ Offset│Timestamp │Key      │Value                  │
├─────────────────────────────────────────────────────┤
│  0    │1708445565│UserServ │Event: {type:"INFO"..} │ ← Consumer начал отсюда
│  1    │1708445566│PaymentS │Event: {type:"ERROR"..}│
│  2    │1708445567│UserServ │Event: {type:"INFO"..} │
│  3    │1708445568│Cache    │Event: {type:"WARN"..} │ ← Consumer здесь
│  4    │1708445569│Database │Event: {type:"ERROR"..}│ ← Consumer может читать отсюда
│  5    │1708445570│UserServ │Event: {type:"INFO"..} │ ← Новые сообщения
│  6    │1708445571│PaymentS │Event: {type:"INFO"..} │
└─────────────────────────────────────────────────────┘

Consumer Group offset (хранится в Kafka __consumer_offsets topic):
  group_id: "event-logger-group"
  topic: "events"
  partition: 0
  offset: 3           ← Consumer обработал до offset 3
  timestamp: 1708445567
```

### Commit offset

Commitсохранение offset'а означает "я обработал все сообщения до offset X".

```java
// Синхронный commit
consumer.commitSync();  // блокирует, пока offset не сохранится

// Асинхронный commit
consumer.commitAsync(); // не blокирует, продолжает работу
```

**Риск с async commit**: если Consumer упадет перед сохранением, offset не сохранится.

---

## 👨‍💼 Лидер и follower

### Роль лидера

Лидер partition'ы:
- Получает все write'ы от Producer'ов
- Отправляет все read'ы Consumer'ам
- Реплицирует данные на фолловеров
- Отслеживает in-sync replicas (ISR)

### Роль фолловера

Фолловер partition'ы:
- Периодически fetch'ит логи с лидера
- Хранит копию данных
- Отправляет heartbeat'ы лидеру
- Может стать новым лидером при падении лидера

### Leader Election при сбое

```
Scenario: Лидер Broker 0 падает

До:
  Partition 0: Leader=0 (Broker 0), Replicas=[0, 1, 2], ISR=[0, 1, 2]

Падение:
  Broker 0 недоступен, не отправляет heartbeat

Обнаружение (через ZooKeeper/KRaft):
  Брокеры обнаруживают отсутствие heartbeat от Broker 0
  Лидер исключается из ISR: ISR=[1, 2]

Election:
  ZooKeeper/Controller выбирает первый живой из ISR
  Выбран: Broker 1

После:
  Partition 0: Leader=1 (Broker 1), Replicas=[0, 1, 2], ISR=[1, 2]
  (Broker 0 еще в replicas, но не в ISR, пока не восстановится)
```

**Гарантия**: min.insync.replicas определяет минимум, который должен быть в ISR для acks=all.

---

## 💾 Физическое хранилище

### Log Segments

Kafka хранит логи в **segments** для управления размером и обслуживанием:

```
partition-0/
├── 00000000000000000000.index      ← индекс (offset → file position)
├── 00000000000000000000.log        ← данные (64MB по умолчанию)
├── 00000000000000000000.timeindex  ← индекс по времени
├── 00000000654321000000.index      ← следующий сегмент
├── 00000000654321000000.log        ← ...
└── ...
```

### Index файлы

Index ускоряет поиск:

```
00000000000000000000.index:
Offset    File_Position
0         0
1000      4096
2000      8192
...

Consumer запрашивает offset 1500:
  Ищет в indx: 1000 < 1500 < 2000
  Берет file_position для 1000
  Сканирует линейно до 1500
```

### Retention и Cleanup

```
Retention policies:

1. Time-based (по умолчанию 7 дней):
   Удаляются сегменты старше 7 дней

2. Size-based:
   Удаляются старые сегменты, если общий размер превышает limit

3. Compact (для таблиц состояния):
   Оставляется только последнее значение для каждого ключа
```

---

## 🔗 Consumer Group и Rebalancing

### Как распределяются партии между Consumer'ами?

```
Topic: "events" (3 партии)
Consumer Group: "event-logger-group"

Scenario 1: 1 Consumer
  Consumer-1: [Partition 0, 1, 2]  ← обрабатывает все

Scenario 2: 2 Consumer'а
  Consumer-1: [Partition 0, 1]     ← rebalance
  Consumer-2: [Partition 2]

Scenario 3: 3 Consumer'а
  Consumer-1: [Partition 0]        ← rebalance (каждый свою)
  Consumer-2: [Partition 1]
  Consumer-3: [Partition 2]

Scenario 4: 4 Consumer'а
  Consumer-1: [Partition 0]        ← rebalance
  Consumer-2: [Partition 1]
  Consumer-3: [Partition 2]
  Consumer-4: []                   ← idle (нет партий)
```

### Как работает Rebalancing?

```
Этап 1: Stop-the-world
  Все Consumer'ы в группе прекращают обработку
  Текущие offset'ы сохраняются (если commitSync)

Этап 2: Reassignment
  Coordinator (лидер группы) перераспределяет партии
  Использует partition.assignment.strategy (RoundRobin, Range, Sticky)

Этап 3: Resume
  Consumer'ы возобновляют обработку с новыми партиями
  Начинают с сохраненных offset'ов

⚠️ Rebalancing может привести к:
  - Задержке обработки
  - Проблемам с heartbeat'ами (если обработка слишком долгая)
  - Временным дублированию/потере сообщений (если нет commitSync)
```

### Heartbeat и Session Management

```java
// Consumer конфигурация
heartbeat.interval.ms = 3000       // Отправляй heartbeat каждые 3 сек
session.timeout.ms = 10000         // Если не видим heartbeat 10 сек → dead
max.poll.interval.ms = 300000      // Максимум между poll() вызовами

// Сценарий:
[0ms] Consumer отправляет heartbeat
[3ms] Consumer отправляет heartbeat
[6ms] Consumer отправляет heartbeat
[9ms] Consumer отправляет heartbeat
[9ms] Начинается обработка сообщения (долгая операция)
[12ms] Consumer должен отправить heartbeat, но занят! ❌
[13ms] Coordinator заметил отсутствие heartbeat'а
[20ms] Coordinator исключает Consumer из группы
[21ms] Начинается rebalancing
[30ms] Consumer заканчивает обработку, но он уже исключен

⚠️ Результат: потенциальная потеря данных!
```

---

## 🧪 Демонстрация концепций

### Код для наблюдения реплик и лидеров

```java
// В KafkaAdminManager.java
var topicInfo = admin.describeTopicInfo("events");
if (topicInfo.isPresent()) {
    TopicInfo info = topicInfo.get();
    for (PartitionInfo partition : info.partitions) {
        System.out.printf("Partition %d:%n", partition.partition);
        System.out.printf("  Leader: %d%n", partition.leader);
        System.out.printf("  Replicas: %s%n", Arrays.toString(partition.replicas));
        System.out.printf("  ISR: %s%n", Arrays.toString(partition.isr));
    }
}
```

### Код для наблюдения offset'ов

```java
// В EventConsumer.java
consumer.printCurrentOffsets();  // Выводит текущие offset'ы Consumer'а

// Результат:
// Partition 0 - Current offset: 42
// Partition 1 - Current offset: 38
// Partition 2 - Current offset: 41
```

---

## 📊 Чек-лист понимания Kafka Internals

Убедитесь, что вы понимаете:

- ✅ Topic разделяется на partitions для масштабируемости
- ✅ Каждая partition имеет одного лидера и несколько фолловеров
- ✅ Ключ события определяет, в какую partition оно идет
- ✅ Offset - это индекс сообщения в partition'е
- ✅ ISR - это реплики, синхронизированные с лидером
- ✅ acks=all означает ждать подтверждения от всех ISR
- ✅ Consumer Group распределяет партии между потребителями
- ✅ Rebalancing происходит при добавлении/удалении Consumer'ов
- ✅ Heartbeat'ы используются для обнаружения мертвых Consumer'ов
- ✅ Offset commit'ы позволяют восстанавливаться после сбоев

---

**Глубокое понимание внутреннего устройства Kafka критично для эффективного использования!**
