package com.kafka.eventlogger;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;

/**
 * KafkaAdminManager предоставляет функции для управления Kafka кластером на уровне администратора.
 * 
 * Связь с главами:
 * - Глава 5 (Managing Apache Kafka Programmatically): AdminClient API для управления топиками,
 *                                                      конфигурацией брокеров, consumer группами
 * - Глава 2 (Installing Kafka): понимание конфигурации брокеров и топиков
 * - Глава 6 (Kafka Internals): партиции, репликация, конфигурация топиков
 * 
 * AdminClient позволяет:
 * 1. Создавать и удалять топики
 * 2. Управлять конфигурацией топиков (retention, compression)
 * 3. Просматривать информацию о кластере (брокеры, topies, consumer groups)
 * 4. Управлять consumer группами
 * 5. Добавлять партиции, удалять записи и другие операции
 */
public class KafkaAdminManager implements AutoCloseable {
    
    private static final Logger logger = LoggerFactory.getLogger(KafkaAdminManager.class);
    
    private AdminClient adminClient;

    /**
     * Конструктор AdminManager'а
     * 
     * @param bootstrapServers адреса брокеров (например, "localhost:9092")
     */
    public KafkaAdminManager(String bootstrapServers) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        this.adminClient = AdminClient.create(props);
        logger.info("KafkaAdminManager инициализирован для брокеров: {}", bootstrapServers);
    }

    /**
     * Создает новый топик в Kafka кластере.
     * 
     * Глава 5: CreateTopicsResult содержит результаты создания для каждого топика
     * Глава 2, 6: при создании топика нужно определить:
     *             - numPartitions: количество партий (для параллельности)
     *             - replicationFactor: количество реплик (для надежности)
     * 
     * Параметры топика:
     * 1. numPartitions: сколько партий создать
     *    Глава 6: больше партий = больше параллелизма, но больше ресурсов
     *    Для учебного проекта: 3 партии достаточно
     * 
     * 2. replicationFactor: сколько копий каждой партии хранить
     *    Глава 6, 7: репликация - основной механизм надежности
     *    - replicationFactor=1: одна копия (быстро, но ненадежно, потеря данных при сбое)
     *    - replicationFactor=2+: несколько копий (надежно, но больше ресурсов)
     *    Для одного брокера: replicationFactor=1 (нельзя создать >1 копию с одним брокером)
     * 
     * @param topicName название топика
     * @param numPartitions количество партий
     * @param replicationFactor количество реплик (факт для одного брокера = 1)
     * @return true если топик создан успешно, false если уже существует
     */
    public boolean createTopic(String topicName, int numPartitions, short replicationFactor) {
        try {
            // Создаем конфигурацию топика
            // Глава 6: конфигурация определяет поведение топика
            Map<String, String> topicConfig = new HashMap<>();
            
            // retention.ms: как долго хранить сообщения в топике
            // -1 = бесконечно (пока не будет удалено)
            // для теста можно оставить по умолчанию (604800000ms = 7 дней)
            topicConfig.put(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(7 * 24 * 60 * 60 * 1000));
            
            // compression.type: тип сжатия сообщений в партии
            // "snappy", "gzip", "lz4", "zstd", "uncompressed"
            topicConfig.put(TopicConfig.COMPRESSION_TYPE_CONFIG, "snappy");
            
            // min.insync.replicas: минимум in-sync реплик для acks=all
            // Глава 7: для надежности с acks=all нужно установить min.insync.replicas
            // обычно = replicationFactor - 1 (если одна реплика падает, остальные продолжают работу)
            if (replicationFactor > 1) {
                topicConfig.put(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(replicationFactor - 1));
            } else {
                // Для одного брокера оставляем 1
                topicConfig.put(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "1");
            }
            
            // cleanup.policy: стратегия удаления старых сообщений
            // "delete" = удалять по retention
            // "compact" = оставлять последнее значение для каждого ключа (для таблиц состояния)
            topicConfig.put(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE);

            // Создаем объект для создания топика
            org.apache.kafka.common.config.ConfigResource cfgResource = 
                    new org.apache.kafka.common.config.ConfigResource(
                            org.apache.kafka.common.config.ConfigResource.Type.TOPIC, 
                            topicName);
            
            // Используем более простое API для создания
            org.apache.kafka.clients.admin.NewTopic newTopic = 
                    new org.apache.kafka.clients.admin.NewTopic(
                            topicName,
                            numPartitions,
                            replicationFactor)
                    .configs(topicConfig);

            // Отправляем запрос на создание топика
            CreateTopicsResult result = adminClient.createTopics(
                    Collections.singletonList(newTopic)
            );

            // Ждем результата (KafkaFuture - асинхронный результат)
            // Глава 5: AdminClient возвращает KafkaFuture для асинхронных операций
            result.values().get(topicName).get();
            
            logger.info("Топик '{}' создан с {} партиями и replicationFactor={}", 
                    topicName, numPartitions, replicationFactor);
            return true;
            
        } catch (ExecutionException e) {
            if (e.getCause() instanceof TopicExistsException) {
                logger.warn("Топик '{}' уже существует", topicName);
                return false;
            } else {
                logger.error("Ошибка при создании топика: {}", e.getMessage());
                throw new RuntimeException(e);
            }
        } catch (InterruptedException e) {
            logger.error("Операция создания топика прервана: {}", e.getMessage());
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    /**
     * Создает топик с параметрами по умолчанию (подходит для учебных целей)
     * - 3 партии (для параллельности)
     * - 1 репликация (для одного брокера)
     * 
     * Глава 6: эти значения хороши для разработки, для продакшена нужны другие
     */
    public boolean createTopicWithDefaults(String topicName) {
        return createTopic(topicName, 3, (short) 1);
    }

    /**
     * Проверяет, существует ли топик
     * 
     * Глава 5: DescribeTopicsResult позволяет получить информацию о топеке
     * 
     * @param topicName название топика
     * @return true если топик существует
     */
    public boolean topicExists(String topicName) {
        try {
            DescribeTopicsResult result = adminClient.describeTopics(
                    Collections.singletonList(topicName)
            );
            result.values().get(topicName).get();
            return true;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof UnknownTopicOrPartException) {
                return false;
            }
            logger.error("Ошибка при проверке существования топика: {}", e.getMessage());
            return false;
        } catch (InterruptedException e) {
            logger.error("Операция прервана: {}", e.getMessage());
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * Получает все топики в кластере
     * 
     * Глава 5: ListTopicsResult возвращает список всех топиков
     * 
     * @return набор названий топиков
     */
    public Set<String> listTopics() {
        try {
            ListTopicsResult result = adminClient.listTopics();
            // Исключаем внутренние топики (начинаются с __)
            return result.names().get();
        } catch (ExecutionException | InterruptedException e) {
            logger.error("Ошибка при получении списка топиков: {}", e.getMessage());
            return Collections.emptySet();
        }
    }

    /**
     * Получает информацию о топике (партии, лидеры, ISR)
     * 
     * Глава 6: информация о партициях включает:
     *          - leader: какой брокер является лидером этой партии
     *          - replicas: на каких брокерах хранятся копии
     *          - isr (in-sync replicas): какие реплики синхронизированы с лидером
     * 
     * @param topicName название топика
     * @return Optional с информацией о топике
     */
    public Optional<TopicInfo> describeTopicInfo(String topicName) {
        try {
            DescribeTopicsResult result = adminClient.describeTopics(
                    Collections.singletonList(topicName)
            );
            var topicDescription = result.values().get(topicName).get();
            
            TopicInfo info = new TopicInfo();
            info.name = topicName;
            info.partitionCount = topicDescription.partitions().size();
            
            for (TopicPartitionInfo partition : topicDescription.partitions()) {
                PartitionInfo partInfo = new PartitionInfo();
                partInfo.partition = partition.partition();
                partInfo.leader = partition.leader() != null ? partition.leader().id() : -1;
                partInfo.replicas = partition.replicas().stream()
                        .mapToInt(br -> br.id()).toArray();
                partInfo.isr = partition.isr().stream()
                        .mapToInt(br -> br.id()).toArray();
                
                info.partitions.add(partInfo);
            }
            
            return Optional.of(info);
        } catch (ExecutionException | InterruptedException e) {
            logger.error("Ошибка при получении информации о топике: {}", e.getMessage());
            return Optional.empty();
        }
    }

    /**
     * Удаляет топик из кластера
     * 
     * ОСТОРОЖНО: эта операция необратима!
     * Все сообщения в топике будут удалены.
     * 
     * Глава 5: DeleteTopicsResult используется для удаления топиков
     * 
     * @param topicName название топика для удаления
     * @return true если успешно удален
     */
    public boolean deleteTopic(String topicName) {
        try {
            DeleteTopicsResult result = adminClient.deleteTopics(
                    Collections.singletonList(topicName)
            );
            result.values().get(topicName).get();
            
            logger.warn("Топик '{}' удален", topicName);
            return true;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof UnknownTopicOrPartException) {
                logger.warn("Топик '{}' не существует", topicName);
                return false;
            }
            logger.error("Ошибка при удалении топика: {}", e.getMessage());
            return false;
        } catch (InterruptedException e) {
            logger.error("Операция удаления прервана: {}", e.getMessage());
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * Закрывает AdminClient и освобождает ресурсы
     */
    @Override
    public void close() {
        if (adminClient != null) {
            adminClient.close();
            logger.info("KafkaAdminManager закрыт");
        }
    }

    /**
     * Информация о топике
     */
    public static class TopicInfo {
        public String name;
        public int partitionCount;
        public java.util.List<PartitionInfo> partitions = new java.util.ArrayList<>();

        @Override
        public String toString() {
            return String.format("Topic: %s (partitions: %d)\n%s",
                    name, partitionCount,
                    partitions.stream()
                            .map(PartitionInfo::toString)
                            .reduce("", (s1, s2) -> s1 + "\n" + s2));
        }
    }

    /**
     * Информация о партии
     */
    public static class PartitionInfo {
        public int partition;
        public int leader;
        public int[] replicas;
        public int[] isr;

        @Override
        public String toString() {
            return String.format("  Partition %d: Leader=%d, Replicas=%s, ISR=%s",
                    partition,
                    leader,
                    java.util.Arrays.toString(replicas),
                    java.util.Arrays.toString(isr));
        }
    }
}
