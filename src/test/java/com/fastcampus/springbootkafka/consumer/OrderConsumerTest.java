package com.fastcampus.springbootkafka.consumer;

import com.fastcampus.springbootkafka.model.OrderEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.TestPropertySource;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"orders"})
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.kafka.consumer.auto-offset-reset=earliest"
})
class OrderConsumerTest {

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Autowired
    private OrderConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer.resetProcessedOrderCount();
    }

    @Test
    void testOrderProcessing() {
        // Given
        OrderEvent order = createTestOrder();
        int initialCount = consumer.getProcessedOrderCount();

        // When
        kafkaTemplate.send("orders", order.getOrderId(), order);

        // Then
        await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            int finalCount = consumer.getProcessedOrderCount();
            assertEquals(initialCount + 1, finalCount, "주문이 처리되어야 합니다");
        });
    }

    @Test
    void testProcessOrderMethod() throws Exception {
        // Given
        OrderEvent order = createTestOrder();
        
        // When & Then
        Method processOrderMethod = OrderConsumer.class.getDeclaredMethod("processOrder", OrderEvent.class);
        processOrderMethod.setAccessible(true);
        
        assertDoesNotThrow(() -> 
            processOrderMethod.invoke(consumer, order)
        );
        
        // 메서드 호출 후 카운트가 증가했는지 확인
        assertEquals(1, consumer.getProcessedOrderCount());
    }

    @Test
    void testMultipleOrderProcessing() {
        // Given
        OrderEvent order1 = createTestOrder();
        OrderEvent order2 = createTestOrder();
        int initialCount = consumer.getProcessedOrderCount();

        // When
        kafkaTemplate.send("orders", order1.getOrderId(), order1);
        kafkaTemplate.send("orders", order2.getOrderId(), order2);

        // Then
        await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            int finalCount = consumer.getProcessedOrderCount();
            assertEquals(initialCount + 2, finalCount, "두 주문이 모두 처리되어야 합니다");
        });
    }

    private OrderEvent createTestOrder() {
        List<OrderEvent.OrderItem> items = List.of(new OrderEvent.OrderItem("prod-1", 2, BigDecimal.valueOf(20.00)));
        return new OrderEvent("order-123", "cust-456", items, BigDecimal.valueOf(40.00), LocalDateTime.now());
    }
}