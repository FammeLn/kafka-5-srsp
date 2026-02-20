# 🚀 Быстрый старт - Simple Kafka Event Logger

Этот файл содержит все необходимые шаги для начала работы с проектом.

---

## ✅ Предусловия

- Java 11 или выше:
  ```bash
  java -version
  ```

- Maven 3.6+:
  ```bash
  mvn -version
  ```

- Apache Kafka 3.5.0 (или совместимая версия)

---

## 📥 Установка Kafka (локально)

### На Linux/Mac:

```bash
# Скачайте Kafka
cd /tmp
wget https://archive.apache.org/dist/kafka/3.5.0/kafka_2.13-3.5.0.tgz

# Распакуйте
tar -xzf kafka_2.13-3.5.0.tgz
cd kafka_2.13-3.5.0

# Запустите Kafka сервер (KRaft mode, без ZooKeeper)
bin/kafka-server-start.sh config/kraft/server.properties &

# Или если используется старый режим с ZooKeeper:
# bin/zookeeper-server-start.sh config/zookeeper.properties &
# bin/kafka-server-start.sh config/server.properties &
```

### На Windows:

```cmd
# Скачайте Kafka и распакуйте в удобное место
cd C:\kafka_2.13-3.5.0

# Запустите Kafka (в одном терминале)
bin\windows\kafka-server-start.bat config\kraft\server.properties

# Проверьте, что сервер запустился посмотрев логи
```

### Проверка

```bash
# Посмотрите логи - должны быть сообщения о успешном старте
tail -f /tmp/kafka_2.13-3.5.0/logs/server.log

# Проверьте наличие топика (опционально)
bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

---

## 🔨 Сборка проекта

```bash
cd simple-kafka-event-logger

# Очистка и сборка
mvn clean package

# Или если хотите пропустить тесты:
mvn clean package -DskipTests
```

**Результат**: JAR файл в `target/simple-kafka-event-logger-1.0.0-jar-with-dependencies.jar`

---

## ▶️ Запуск приложения

### Вариант 1: Через Maven

```bash
mvn exec:java -Dexec.mainClass="com.kafka.eventlogger.EventLoggerApplication"
```

### Вариант 2: Через JAR

```bash
java -jar target/simple-kafka-event-logger-1.0.0-jar-with-dependencies.jar
```

### Вариант 3: С добавленным classpath

```bash
java -cp target/simple-kafka-event-logger-1.0.0-jar-with-dependencies.jar \
    com.kafka.eventlogger.EventLoggerApplication
```

---

## 💬 Использование приложения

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

Введите 'help' для справки, 'exit' для выхода
```

### Примеры команд

```
help
```
Показать справку

```
INFO|UserService|Пользователь вошел|userId=123
```
Отправить INFO событие

```
ERROR|PaymentService|Ошибка платежа|orderId=456
```
Отправить ERROR событие

```
stats
```
Показать статистику отправленных/полученных событий

```
exit
```
Выход из приложения

### Примеры вывода

```
✓ Событие отправлено [partition=1, offset=42]
📨 Получено: [14:32:45.123] INFO     | UserService | Пользователь вошел | userId=123

ERROR|Database|Ошибка подключения|retry=3
✓ Событие отправлено [partition=0, offset=43]
📨 Получено: [14:32:50.456] ERROR    | Database | Ошибка подключения | retry=3
```

---

## 📚 Изучение проекта

### 1. Прочитайте главный README

```bash
cd simple-kafka-event-logger
cat README.md
```

### 2. Выполните пошаговые задания

```bash
cat docs/TASKS.md
```

Задания помогут глубоко разобраться в каждой главе книги.

### 3. Проверьте свой уровень понимания

```bash
cat docs/QUIZ.md
```

52 вопросов для проверки знаний по всем 7 главам.

### 4. Изучите примеры кода

```bash
cat docs/EXAMPLES.md
```

8 полноценных примеров, готовых к компиляции и запуску.

### 5. Поймите внутреннее устройство

```bash
cat docs/INTERNALS.md
```

Подробные объяснения того, как работает Kafka под капотом.

---

## 🐛 Решение проблем

### Проблема: "Unable to connect to broker"

**Решение**: Убедитесь, что Kafka запущен:
```bash
# Проверьте на localhost:9092
netstat -an | grep 9092
# или
lsof -i :9092
```

Если Kafka не запущена - запустите её:
```bash
cd /tmp/kafka_2.13-3.5.0
bin/kafka-server-start.sh config/kraft/server.properties &
```

### Проблема: "Topic not found"

**Решение**: Приложение автоматически создает топик при первом запуске. Если ошибка остается:
```bash
# Проверьте, что топик создан
bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# Если нет - создайте вручную
bin/kafka-topics.sh --create \
  --topic events \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092
```

### Проблема: "Port already in use"

**Решение**: Убедитесь, что на этом порту не запущен другой экземпляр Kafka:
```bash
# Убейте процесс
kill -9 $(lsof -t -i :9092)

# Или измените порт в конфигурации Kafka
```

### Проблема: Consumer не получает сообщения

**Решение**:
1. Убедитесь, что Producer отправляет сообщения
2. Проверьте, что Consumer рабочает (должны быть логи в консоли)
3. Проверьте, что group.id правильный
4. Проверьте логи ошибок

---

## 📊 Команды Kafka для отладки

### Список топиков
```bash
kafka-topics.sh --list --bootstrap-server localhost:9092
```

### Информация о топике
```bash
kafka-topics.sh --describe --topic events --bootstrap-server localhost:9092
```

### Просмотр сообщений в топике
```bash
kafka-console-consumer.sh --topic events \
  --from-beginning \
  --bootstrap-server localhost:9092
```

### Подсчет сообщений
```bash
kafka-run-class.sh kafka.tools.JmxTool \
  --object-name kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec
```

### Информация о Consumer группе
```bash
kafka-consumer-groups.sh --group event-logger-group \
  --describe \
  --bootstrap-server localhost:9092
```

---

## 🎯 Что дальше?

### Шаг 1: Базовое понимание
1. Запустите приложение
2. Отправьте несколько событий
3. Посмотрите, как они отображаются

### Шаг 2: Изучение кода
1. Откройте `Event.java` - модель данных
2. Откройте `EventProducer.java` - отправка сообщений
3. Откройте `EventConsumer.java` - получение сообщений

### Шаг 3: Практические задания
1. Выполните задания из `docs/TASKS.md`
2. Модифицируйте код согласно заданиям
3. Запустите и проверьте результаты

### Шаг 4: Проверка знаний
1. Ответьте на вопросы в `docs/QUIZ.md`
2. Запустите примеры из `docs/EXAMPLES.md`
3. Экспериментируйте с конфигурацией

### Шаг 5: Расширение
1. Добавьте новые функции (см. идеи расширения в README.md)
2. Используйте несколько Consumer'ов
3. Интегрируйте с базой данных

---

## 📖 Полезные команды для разработки

### Пересборка без тестов (быстро)
```bash
mvn clean package -DskipTests -q
```

### Запуск с логами на DEBUG уровне
```bash
KAFKA_LOG4J_OPTS="-Dlog4j.configuration=file://$PWD/log4j.properties" \
java -jar target/simple-kafka-event-logger-1.0.0-jar-with-dependencies.jar
```

### Очистка Kafka состояния (опасно!)
```bash
# Удалить все топики и offsets
rm -rf /tmp/kafka-logs
rm -rf /tmp/kraft-combined-logs

# Перезапустить Kafka
```

---

## 🆘 Получение помощи

1. **Читайте логи** - они содержат информацию об ошибках
2. **Проверьте документацию** - см. README.md и docs/
3. **Запустите примеры** - docs/EXAMPLES.md содержит рабочий код
4. **Читайте комментарии в коде** - они объясняют ключевые концепции

---

## 🎓 Рекомендуемый путь обучения

**День 1: Как пользоваться приложением**
- Установка и запуск
- Отправка/получение событий
- Понимание вывода

**День 2: Изучение Producer и Consumer**
- Прочитайте EventProducer.java (стр. 1-50)
- Прочитайте EventConsumer.java (стр. 1-50)
- Выполните задания 1-2 из TASKS.md

**День 3: Конфигурация надежности**
- Изучите конфигурацию надежности (Глава 7)
- Выполните задание 4 из TASKS.md
- Ответьте на вопросы 7.x из QUIZ.md

**День 4: AdminClient и Internals**
- Выполните задание 6 из TASKS.md
- Прочитайте docs/INTERNALS.md
- Ответьте на вопросы 6.x из QUIZ.md

**День 5: Расширение и практика**
- Выполните задание 10 из TASKS.md
- Запустите все примеры из docs/EXAMPLES.md
- Ответьте на все вопросы в QUIZ.md

---

**Окончательная проверка:**

Если вы можете:
- ✅ Запустить приложение и отправить событие
- ✅ Объяснить разницу между acks=all и acks=1
- ✅ Понять, как работает rebalancing
- ✅ Использовать AdminClient
- ✅ Ответить на 45+ вопросов из QUIZ.md

Тогда вы готовы использовать Kafka в реальных проектах! 🎉

---

**Успехов в изучении Apache Kafka!**
