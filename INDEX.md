# 📑 Индекс ресурсов - Simple Kafka Event Logger

Полный навигационный индекс всех документов и кода проекта.

---

## 🚀 Начало работы

### Для новый пользователей
1. **Прочитайте**: [README.md](README.md) - обзор проекта (5 мин)
2. **Откройте**: [simple-kafka-event-logger/QUICKSTART.md](simple-kafka-event-logger/QUICKSTART.md) - инструкции установки (10 мин)
3. **Запустите**: Основное приложение и отправьте первое событие (15 мин)

### Для опытных разработчиков
1. **Просмотрите**: [PROJECT_SUMMARY.md](PROJECT_SUMMARY.md) - полная статистика проекта (5 мин)
2. **Изучите код**: Быстро посмотрите основные классы (20 мин)
3. **Выберите задание**: Начните с Задания 4-5 из [TASKS.md](simple-kafka-event-logger/docs/TASKS.md)

---

## 📚 Документация по уровням

### Уровень 1: Базика (День 1-2)
- [README.md (root)](README.md) - обзор SRSP проекта
- [simple-kafka-event-logger/QUICKSTART.md](simple-kafka-event-logger/QUICKSTART.md) - быстрый старт
- [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) Глава 1 вопросы - базовые концепции

### Уровень 2: Producer и Consumer (День 3-4)
- [simple-kafka-event-logger/README.md](simple-kafka-event-logger/README.md) - полное описание
- [TASKS.md](simple-kafka-event-logger/docs/TASKS.md) Задания 2-3 - Producer и Consumer
- [EXAMPLES.md](simple-kafka-event-logger/docs/EXAMPLES.md) примеры 1-3 - использование
- [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) главы 3-4 вопросы

### Уровень 3: Конфигурация надежности (День 5-6)
- [TASKS.md](simple-kafka-event-logger/docs/TASKS.md) Задания 4-5 - надежность
- [EXAMPLES.md](simple-kafka-event-logger/docs/EXAMPLES.md) пример 5 - проверка доставки
- [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) глава 7 вопросы

### Уровень 4: Admin и Internals (День 7-8)
- [TASKS.md](simple-kafka-event-logger/docs/TASKS.md) Задания 6-7 - AdminClient и партиции
- [INTERNALS.md](simple-kafka-event-logger/docs/INTERNALS.md) - полное объяснение Kafka Internals
- [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) главы 5-6 вопросы

### Уровень 5: Практика и проверка (День 9-10)
- [EXAMPLES.md](simple-kafka-event-logger/docs/EXAMPLES.md) примеры 6-8 - сложные сценарии
- [TASKS.md](simple-kafka-event-logger/docs/TASKS.md) Задания 8-10 - итоговые
- [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) итоговые вопросы - проверка

---

## 💻 Исходный код

### Основные классы (src/main/java/com/kafka/eventlogger/)

#### 1. Event.java
- **Размер**: 152 строк
- **Назначение**: Модель данных события
- **Ключевые методы**: toJson(), fromJson(), toBytes(), fromBytes(), toDisplayString()
- **Связь**: Главы 3, 4, 6
- **Для изучения**: Сериализация, моделирование данных

#### 2. EventProducer.java
- **Размер**: 351 строк
- **Назначение**: Отправка событий в Kafka
- **Ключевые методы**: sendSync(), sendAsync(), close()
- **Конфигурация**: acks=all, retries=3, batching, compression
- **Связь**: Главы 2, 3, 7
- **Для изучения**: Producer конфигурация, синхронная/асинхронная отправка

#### 3. EventConsumer.java
- **Размер**: 443 строк
- **Назначение**: Получение событий из Kafka
- **Ключевые методы**: startPollingLoop(), startPollingLoopAsync(), stopPolling()
- **Конфигурация**: enable.auto.commit=false, manual commits
- **Связь**: Главы 2, 4, 7
- **Для изучения**: Consumer Groups, poll loop, offset management

#### 4. KafkaAdminManager.java
- **Размер**: 361 строк
- **Назначение**: Программное управление Kafka
- **Ключевые методы**: createTopic(), describeTopicInfo(), deleteTopic(), listTopics()
- **Связь**: Главы 2, 5, 6
- **Для изучения**: AdminClient API, управление топиками

#### 5. EventLoggerApplication.java
- **Размер**: 312 строк
- **Назначение**: Главное приложение с интерфейсом
- **Ключевые методы**: main(), startInteractiveInput()
- **Связь**: Все главы (1-7)
- **Для изучения**: Интеграция всех компонентов

### Конфигурация
- [pom.xml](simple-kafka-event-logger/pom.xml) - Maven конфигурация, зависимости

---

## 📖 Документация обучения

### 1. [QUICKSTART.md](simple-kafka-event-logger/QUICKSTART.md)
**Назначение**: Быстрый старт  
**Размер**: 500+ строк  
**Содержание**:
- Установка Kafka локально
- Сборка Maven проекта
- Запуск приложения
- Примеры использования
- Решение проблем
- Рекомендуемый путь обучения

**Когда читать**: Первое, что нужно открыть!

### 2. [README.md (в папке проекта)](simple-kafka-event-logger/README.md)
**Назначение**: Полное описание проекта  
**Размер**: 1200+ строк  
**Содержание**:
- Цели обучения по главам
- Описание каждого класса
- Таблицы конфигурации
- Примеры использования
- Идеи расширения
- Вопросы для размышления

**Когда читать**: После QUICKSTART, для понимания архитектуры

### 3. [TASKS.md](simple-kafka-event-logger/docs/TASKS.md)
**Назначение**: Пошаговые практические задания  
**Размер**: 550+ строк  
**Содержание**: 10 заданий с кодом и объяснениями
- Задание 1: Сериализация
- Задание 2: Producer синхронно
- Задание 3: Consumer
- Задание 4: Надежность Producer
- Задание 5: Управление offsets
- Задание 6: AdminClient
- Задание 7: Партиции
- Задание 8: Мониторинг
- Задание 9: Consumer Groups
- Задание 10: Расширение

**Когда использовать**: Основной материал для обучения через практику

### 4. [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md)
**Назначение**: Проверка понимания  
**Размер**: 800+ строк  
**Содержание**: 52 вопроса + итоговые вопросы
- По 4-6 вопросов на каждую главу
- С подробными объяснениями ответов
- Итоговые сложные вопросы
- Система оценивания

**Когда использовать**: Для самотестирования после каждой главы

### 5. [EXAMPLES.md](simple-kafka-event-logger/docs/EXAMPLES.md)
**Назначение**: Готовые примеры кода  
**Размер**: 700+ строк  
**Содержание**: 8 полноценных примеров
1. Базовое использование
2. Producer синхронная/асинхронная отправка
3. Consumer получение и обработка
4. AdminClient управление топиками
5. Проверка надежности доставки
6. Обработка разных типов событий
7. Multiple consumers в группе
8. Обработка ошибок

**Когда использовать**: Для изучения через примеры и адаптации под свои нужды

### 6. [INTERNALS.md](simple-kafka-event-logger/docs/INTERNALS.md)
**Назначение**: Объяснение внутреннего устройства  
**Размер**: 900+ строк  
**Содержание**:
- Архитектура кластера
- Topics и Partitions
- Распределение по партициям
- Репликация и Leader/Follower
- Offset и commits
- Physical storage
- Consumer Groups и Rebalancing
- Heartbeats и Session Management
- Диаграммы ASCII

**Когда использовать**: Для глубокого понимания "как работает Kafka"

---

## 🗂️ Структура файлов

```
kafka-5-srsp/
│
├── README.md                                # ← НАЧНИТЕ ЗДЕСЬ при первом запуске
├── PROJECT_SUMMARY.md                       # Полная статистика проекта
├── INDEX.md                                 # Этот файл
│
└── simple-kafka-event-logger/
    │
    ├── QUICKSTART.md                        # ← ВТОРОЕ прочитайте это
    ├── README.md                            # Полное описание
    ├── pom.xml                              # Maven конфигурация
    │
    ├── src/main/java/com/kafka/eventlogger/
    │   ├── Event.java                       # Модель данных
    │   ├── EventProducer.java               # Producer
    │   ├── EventConsumer.java               # Consumer
    │   ├── KafkaAdminManager.java           # AdminClient
    │   └── EventLoggerApplication.java      # Главное приложение
    │
    └── docs/
        ├── TASKS.md                         # 10 заданий
        ├── QUIZ.md                          # 52 вопроса
        ├── EXAMPLES.md                      # 8 примеров
        └── INTERNALS.md                     # Объяснение Internals
```

---

## 📊 Предложенный путь обучения

### День 1: Знакомство и установка
- [ ] Прочитайте [README.md](README.md) (5 мин)
- [ ] Прочитайте [QUICKSTART.md](simple-kafka-event-logger/QUICKSTART.md) (15 мин)
- [ ] Установите Kafka
- [ ] Соберите и запустите приложение (20 мин)
- [ ] Отправьте первое событие (10 мин)

### День 2: Базовые концепции
- [ ] Прочитайте главу 1 в [simple-kafka-event-logger/README.md](simple-kafka-event-logger/README.md) (20 мин)
- [ ] Ответьте на вопросы 1.x в [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) (15 мин)
- [ ] Выполните [Задание 1](simple-kafka-event-logger/docs/TASKS.md#-задание-1) (20 мин)

### День 3: Producer
- [ ] Прочитайте главы 2-3 в [README.md](simple-kafka-event-logger/README.md) (30 мин)
- [ ] Ответьте на вопросы 3.x в [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) (15 мин)
- [ ] Выполните [Задание 2](simple-kafka-event-logger/docs/TASKS.md#-задание-2) (30 мин)
- [ ] Запустите [Пример 2](simple-kafka-event-logger/docs/EXAMPLES.md#-пример-2) (10 мин)

### День 4: Consumer
- [ ] Прочитайте главу 4 в [README.md](simple-kafka-event-logger/README.md) (30 мин)
- [ ] Ответьте на вопросы 4.x в [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) (15 мин)
- [ ] Выполните [Задание 3](simple-kafka-event-logger/docs/TASKS.md#-задание-3) (30 мин)
- [ ] Запустите [Пример 3](simple-kafka-event-logger/docs/EXAMPLES.md#-пример-3) (10 мин)

### День 5: Надежность (часть 1)
- [ ] Прочитайте конфигурацию надежности в [README.md](simple-kafka-event-logger/README.md) (20 мин)
- [ ] Ответьте на вопросы 7.x в [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) (15 мин)
- [ ] Выполните [Задание 4](simple-kafka-event-logger/docs/TASKS.md#-задание-4) (30 мин)

### День 6: Надежность (часть 2) и AdminClient
- [ ] Выполните [Задание 5](simple-kafka-event-logger/docs/TASKS.md#-задание-5) (30 мин)
- [ ] Прочитайте главу 5 в [README.md](simple-kafka-event-logger/README.md) (20 мин)
- [ ] Ответьте на вопросы 5.x в [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) (15 мин)
- [ ] Выполните [Задание 6](simple-kafka-event-logger/docs/TASKS.md#-задание-6) (20 мин)

### День 7: Internals (часть 1)
- [ ] Прочитайте раздел Internals в [README.md](simple-kafka-event-logger/README.md) (20 мин)
- [ ] Ответьте на вопросы 6.x в [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) (15 мин)
- [ ] Выполните [Задание 7](simple-kafka-event-logger/docs/TASKS.md#-задание-7) (30 мин)

### День 8: Internals (часть 2)
- [ ] Прочитайте [INTERNALS.md](simple-kafka-event-logger/docs/INTERNALS.md) в полном объеме (60 мин)
- [ ] Перечитайте нужные разделы (30 мин)
- [ ] Выполните [Задания 8-9](simple-kafka-event-logger/docs/TASKS.md) (40 мин)

### День 9: Примеры и практика
- [ ] Запустите все [примеры из EXAMPLES.md](simple-kafka-event-logger/docs/EXAMPLES.md) (60 мин)
- [ ] Модифицируйте примеры под свои нужды (30 мин)

### День 10: Проверка и расширение
- [ ] Ответьте на итоговые вопросы в [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) (30 мин)
- [ ] Выполните [Задание 10 - Расширение](simple-kafka-event-logger/docs/TASKS.md#-задание-10) (60 мин)
- [ ] Проверьте себя: можете ли вы объяснить все концепции?

---

## 🔍 Поиск по темам

### Я хочу изучить Topic и Partitions
1. Прочитайте: [simple-kafka-event-logger/README.md - Понимание Topic и Partitions](simple-kafka-event-logger/README.md#-topic-и-partitions)
2. Выполните: [Задание 7 - Изучение партиций](simple-kafka-event-logger/docs/TASKS.md#-задание-7)
3. Прочитайте: [INTERNALS.md - Topic и Partitions](simple-kafka-event-logger/docs/INTERNALS.md#-topic-и-partitions)
4. Ответьте на: [QUIZ - Вопрос 1.2](simple-kafka-event-logger/docs/QUIZ.md)

### Я хочу изучить Producer
1. Прочитайте: [README.md - EventProducer.java](simple-kafka-event-logger/README.md#-eventproducerjava)
2. Изучите код: [EventProducer.java](simple-kafka-event-logger/src/main/java/com/kafka/eventlogger/EventProducer.java)
3. Выполните: [Задание 2](simple-kafka-event-logger/docs/TASKS.md#-задание-2)
4. Запустите: [Пример 2](simple-kafka-event-logger/docs/EXAMPLES.md#-пример-2)
5. Ответьте на: [QUIZ Глава 3](simple-kafka-event-logger/docs/QUIZ.md#-глава-3-kafka-producers---отправка-сообщений)

### Я хочу изучить Consumer
1. Прочитайте: [README.md - EventConsumer.java](simple-kafka-event-logger/README.md#-eventconsumerjava)
2. Изучите код: [EventConsumer.java](simple-kafka-event-logger/src/main/java/com/kafka/eventlogger/EventConsumer.java)
3. Выполните: [Задание 3](simple-kafka-event-logger/docs/TASKS.md#-задание-3)
4. Запустите: [Пример 3](simple-kafka-event-logger/docs/EXAMPLES.md#-пример-3)
5. Ответьте на: [QUIZ Глава 4](simple-kafka-event-logger/docs/QUIZ.md#-глава-4-kafka-consumers---получение-сообщений)

### Я хочу изучить надежность
1. Прочитайте: [simple-kafka-event-logger/README.md - Конфигурация для различных сценариев](simple-kafka-event-logger/README.md#-конфигурация-для-различных-сценариев)
2. Выполните: [Задания 4-5](simple-kafka-event-logger/docs/TASKS.md#-задание-4-и-5)
3. Запустите: [Пример 5](simple-kafka-event-logger/docs/EXAMPLES.md#-пример-5)
4. Ответьте на: [QUIZ Глава 7](simple-kafka-event-logger/docs/QUIZ.md#-глава-7-reliable-data-delivery---надежная-доставка)

### Я хочу изучить AdminClient
1. Прочитайте: [README.md - KafkaAdminManager.java](simple-kafka-event-logger/README.md#-kafkaadminmanagerjava)
2. Изучите код: [KafkaAdminManager.java](simple-kafka-event-logger/src/main/java/com/kafka/eventlogger/KafkaAdminManager.java)
3. Выполните: [Задание 6](simple-kafka-event-logger/docs/TASKS.md#-задание-6)
4. Запустите: [Пример 4](simple-kafka-event-logger/docs/EXAMPLES.md#-пример-4)
5. Ответьте на: [QUIZ Глава 5](simple-kafka-event-logger/docs/QUIZ.md#-глава-5-managing-kafka-programmatically---administruetsya)

### Я хочу изучить Internals
1. Прочитайте: [INTERNALS.md](simple-kafka-event-logger/docs/INTERNALS.md) полностью (90 мин)
2. Выполните: [Задание 7-9](simple-kafka-event-logger/docs/TASKS.md)
3. Ответьте на: [QUIZ Глава 6](simple-kafka-event-logger/docs/QUIZ.md#-глава-6-kafka-internals---внутреннее-устройство)

---

## ✅ Контрольный список завершения

Когда вы завершите весь проект, вы должны уметь:

### Понимание концепций
- [ ] Объяснить что такое Topic и Partition
- [ ] Объяснить что такое Consumer Group
- [ ] Объяснить разницу между Producer и Consumer
- [ ] Объяснить что такое Offset
- [ ] Объяснить что такое rebalancing

### Использование Producer
- [ ] Создать Producer
- [ ] Отправить сообщение синхронно
- [ ] Отправить сообщение асинхронно
- [ ] Конфигурировать надежность (acks, retries)
- [ ] Понимать батчинг и экомпрессию

### Использование Consumer
- [ ] Создать Consumer
- [ ] Получать сообщения через poll()
- [ ] Управлять offsets (commitSync, commitAsync)
- [ ] Использовать Consumer Groups
- [ ] Понимать rebalancing

### Управление через AdminClient
- [ ] Создавать топики программно
- [ ] Удалять топики
- [ ] Получать информацию о топиках
- [ ] Просматривать partition информацию

### Понимание Internals
- [ ] Объяснить роль Leader и Follower
- [ ] Объяснить что такое ISR
- [ ] Понимать процесс репликации
- [ ] Объяснить как выбирается новый лидер
- [ ] Понимать физическое хранилище (segments, indexes)

### Надежность
- [ ] Отличать at-most-once от at-least-once
- [ ] Конфигурировать надежность Producer'а
- [ ] Конфигурировать надежность Consumer'а
- [ ] Делать правильный выбор для своего use case

---

## 📞 Быстрые ответы на частые вопросы

### В каком порядке читать документы?
1. [README.md](README.md) (root)
2. [QUICKSTART.md](simple-kafka-event-logger/QUICKSTART.md)
3. [simple-kafka-event-logger/README.md](simple-kafka-event-logger/README.md)
4. [TASKS.md](simple-kafka-event-logger/docs/TASKS.md) (по мере выполнения)
5. [EXAMPLES.md](simple-kafka-event-logger/docs/EXAMPLES.md)
6. [QUIZ.md](simple-kafka-event-logger/docs/QUIZ.md) (для проверки)
7. [INTERNALS.md](simple-kafka-event-logger/docs/INTERNALS.md) (для глубокого понимания)

### Сколько времени занимает полное обучение?
- Базовое понимание: 2-3 дня (20 часов)
- Полное понимание: 10-15 дней (100+ часов)
- Практический опыт: 4 недели

### С каким заданием начать?
Начните с [Задания 1](simple-kafka-event-logger/docs/TASKS.md#-задание-1), потом делайте по порядку.

### Что нужно для запуска приложения?
- Java 11+
- Maven 3.6+
- Apache Kafka 3.5.0 (установленная и запущенная)
- Internet для скачивания Maven dependencies

---

**Удачи в изучении Apache Kafka!** 🚀
