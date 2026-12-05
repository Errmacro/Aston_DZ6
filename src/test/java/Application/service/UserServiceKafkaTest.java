package Application.service;

import Application.dto.UserCreateDto;
import Application.entity.User;
import Application.events.EventType;
import Application.events.UserEvent;
import Application.mappers.UserMapper;
import Application.repository.UserRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.bean.override.mockito.MockitoBean;


import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;

@SpringBootTest(properties = {
        "spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JsonSerializer",
        "spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.JsonDeserializer",
        "spring.kafka.consumer.properties.spring.json.trusted.packages=*",
        "spring.datasource.url=jdbc:h2:mem:testdb;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop"
})
@EmbeddedKafka(partitions = 1, topics = {"user-notifications"})
public class UserServiceKafkaTest {


    private static final Logger log = LoggerFactory.getLogger(UserServiceKafkaTest.class);

    @Autowired
    private UserService userService;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @MockitoBean
    private UserRepository userRepository;

    @MockitoBean
    private UserMapper userMapper;

    private Consumer<String, String> consumer;

    @BeforeEach
    void setUp() {
        Map<String, Object> consumerProps = new HashMap<>(KafkaTestUtils.consumerProps("test-group", "true", embeddedKafkaBroker));
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        consumer = new DefaultKafkaConsumerFactory<String, String>(consumerProps).createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, "user-notifications");
    }

    @AfterEach
    void tearDown() {
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    void testSendEventWhenUserCreated() throws Exception {
        log.info("=== ТЕСТ НАЧАЛСЯ ===");

        UserCreateDto dto = new UserCreateDto();
        dto.setEmail("test@example.com");

        User mockUser = new User();
        mockUser.setEmail("test@example.com");


        Mockito.when(userMapper.toEntity(any(UserCreateDto.class))).thenReturn(mockUser);
        Mockito.when(userRepository.save(any(User.class))).thenReturn(mockUser);

        log.info("=== МОКИ НАСТРОЕНЫ, ВЫЗЫВАЕМ СЕРВИС ===");

        userService.addUser(dto);

        log.info("=== СЕРВИС ВЫПОЛНЕН, ЧИТАЕМ KAFKA ===");


        ConsumerRecords<String, String> records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));
        assertEquals(1, records.count());

        ConsumerRecord<String, String> record = records.iterator().next();
        String messageValue = record.value();

        log.info("=== ПОЛУЧЕНО СООБЩЕНИЕ: {} ===", messageValue);

        try {
            java.nio.file.Files.writeString(
                    java.nio.file.Path.of("target/kafka_message_proof.json"),
                    messageValue
            );
            log.info("Сообщение успешно сохранено в файл target/kafka_message_proof.json");
        } catch (Exception e) {
            log.error("Не удалось сохранить файл", e);
        }


        ObjectMapper objectMapper = new ObjectMapper();
        UserEvent event = objectMapper.readValue(messageValue, UserEvent.class);

        assertNotNull(event);
        assertEquals(EventType.CREATE, event.getType());
        assertEquals("test@example.com", event.getEmail());

        log.info("=== ТЕСТ УСПЕШНО ЗАВЕРШЕН ===");
    }
}