package com.alura.pix;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"pix-topic"})
@ActiveProfiles("test")
class PixprodutorApplicationTests {

    @Test
    void contextLoads() {
    }
}
