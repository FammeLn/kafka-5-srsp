# 📚 Kafka-5-SRSP: Проект изучения Apache Kafka

> Полный образовательный проект для изучения Apache Kafka на основе первых 7 глав книги "Kafka: The Definitive Guide" (второе издание)

## 🎯 Обзор

**SRSP** (Stream Real-time System Patterns) - это образовательный репозиторий, содержащий практический проект для углубленного изучения Apache Kafka.

### Содержит:

- **Simple Kafka Event Logger** - полнофункциональное консольное приложение на Java 11+
- **5 классов ядра** - Event, EventProducer, EventConsumer, KafkaAdminManager, EventLoggerApplication
- **4 документа обучения** - TASKS (10 заданий), QUIZ (52 вопроса), EXAMPLES (8 примеров), INTERNALS (детальное объяснение)
- **Maven проект** - с правильной конфигурацией зависимостей и сборки

---

## 🚀 Быстрый старт

```bash
# 1. Перейдите в директорию проекта
cd simple-kafka-event-logger

# 2. Соберите проект
mvn clean package

# 3. Запустите приложение
java -jar target/simple-kafka-event-logger-1.0.0-jar-with-dependencies.jar
```

**Полные инструкции см. в** [QUICKSTART.md](simple-kafka-event-logger/QUICKSTART.md)

---

## 📖 Структура проекта

```
kafka-5-srsp/
├── simple-kafka-event-logger/
│   ├── pom.xml                              # Maven конфигурация
│   ├── README.md                            # Полное описание проекта
│   ├── QUICKSTART.md                        # Быстрый старт
│   ├── src/main/java/com/kafka/eventlogger/
│   │   ├── Event.java                       # Модель данных события
│   │   ├── EventProducer.java               # Producer для отправки
│   │   ├── EventConsumer.java               # Consumer для получения
│   │   ├── KafkaAdminManager.java           # AdminClient для управления
│   │   └── EventLoggerApplication.java      # Главное приложение
│   └── docs/
│       ├── TASKS.md                         # 10 пошаговых заданий
│       ├── QUIZ.md                          # 52 вопроса для проверки
│       ├── EXAMPLES.md                      # 8 готовых примеров кода
│       └── INTERNALS.md                     # Устройство Kafka
└── README.md                                # Этот файл
```

---

## 📚 Содержание обучения

Проект охватывает **первые 7 глав** книги "Kafka: The Definitive Guide":

### Глава 1: Meet Kafka
- Концепции publish/subscribe
- Topics, partitions, producers, consumers
- Use cases и история Kafka

### Глава 2: Installing Kafka
- Установка и конфигурация
- bootstrap.servers и основные параметры
- Выбор оборудования

### Глава 3: Kafka Producers
- Создание и конфигурация producer'а
- Синхронная и асинхронная отправка
- Конфигурация надежности (acks, retries)
- Сериализация и ключи

### Глава 4: Kafka Consumers
- Создание и конфигурация consumer'а
- Consumer Groups и rebalancing
- Poll loop - основной цикл получения
- Управление offsets: auto.commit, manual commits

### Глава 5: Managing Kafka Programmatically
- AdminClient API
- Создание/удаление топиков
- Управление конфигурацией
- Просмотр метаданных кластера

### Глава 6: Kafka Internals
- Архитектура кластера
- Партиции и распределение данных
- Лидеры и фолловеры
- Репликация и ISR
- Физическое хранилище

### Глава 7: Reliable Data Delivery
- Уровни надежности: at-most-once, at-least-once
- Конфигурация надежности producer'а
- Конфигурация надежности consumer'а

---

## 📝 Обучающие материалы

### Пошаговые задания (TASKS.md)

10 заданий с возрастающей сложностью охватывающих все 7 глав.

### Вопросы для самотестирования (QUIZ.md)

52 вопроса, разделенные по главам для проверки знаний.

### Практические примеры (EXAMPLES.md)

8 полноценных примеров, готовых к компиляции и запуску.

### Детальное объяснение внутреннего устройства (INTERNALS.md)

Подробные объяснения архитектуры Kafka и её компонентов.

---

## 💻 Используемые технологии

- Java 11+
- Maven 3.6+
- Apache Kafka 3.5.0
- Kafka Java Client
- SLF4J + GSON

---

## 🎯 Цели обучения

После завершения проекта вы сможете:

1. ✅ Понимать архитектуру Apache Kafka
2. ✅ Создавать и конфигурировать Producer'ы
3. ✅ Создавать и конфигурировать Consumer'ы
4. ✅ Конфигурировать надежность доставки
5. ✅ Использовать AdminClient
6. ✅ Понимать внутреннее устройство Kafka
7. ✅ Диагностировать проблемы

---

## 📊 План обучения

Рекомендуемый порядок:
1. **День 1-2**: Установка и запуск приложения
2. **День 3-5**: Изучение Producer и Consumer
3. **День 6-7**: Конфигурация надежности
4. **День 8-9**: AdminClient и Internals
5. **День 10**: Практические примеры и самотестирование

Каждый день - примерно 1-2 часа учебы.

---

## 🔧 Требования

### Минимальные требования
- Java 11+
- Maven 3.6+
- Apache Kafka 3.5.0
- 4GB RAM

### Рекомендуемая ОС
- Linux (Ubuntu 20.04+)
- macOS (10.15+)
- Windows 10+ (с WSL2)

---

## 🚨 Первые шаги

1. Откройте [QUICKSTART.md](simple-kafka-event-logger/QUICKSTART.md)
2. Установите и запустите Kafka
3. Соберите и запустите приложение
4. Отправьте первое событие

---

## 📚 Основная документация

- [QUICKSTART.md](simple-kafka-event-logger/QUICKSTART.md) - быстрый старт
- [README.md](simple-kafka-event-logger/README.md) - полное описание
- [TASKS.md](simple-kafka-event-logger/docs/TASKS.md) - 10 заданий
- [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) - 52 вопроса
- [EXAMPLES.md](simple-kafka-event-logger/docs/EXAMPLES.md) - 8 примеров
- [INTERNALS.md](simple-kafka-event-logger/docs/INTERNALS.md) - архитектура

---

## 📖 Ресурсы

- [Официальная документация Kafka](https://kafka.apache.org/documentation/)
- [Kafka GitHub](https://github.com/apache/kafka)
- [Kafka Java API](https://kafka.apache.org/36/javadoc/)

---

## ✍️ Автор

Образовательный проект SRSP (Stream Real-time System Patterns) на основе книги:

**"Kafka: The Definitive Guide: Real-Time Data and Stream Processing at Scale"** (Second Edition)
- Гвен Шапира (Gwen Shapira)
- Тод Палино (Todd Palino)
- Раджини Сивараме (Rajini Sivaram)
- Крит Петти (Krit Petty)

---

**Готовы начать? Откройте [QUICKSTART.md](simple-kafka-event-logger/QUICKSTART.md)!** 🚀
