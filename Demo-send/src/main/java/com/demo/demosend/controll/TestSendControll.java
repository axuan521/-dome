package com.demo.demosend.controll;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class TestSendControll {
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;



    @Autowired
    private StringRedisTemplate redis;

    // 发消息：GET http://localhost/kafka/send?msg=hello
    @GetMapping("/send")
    public String send(@RequestParam String msg) {
        kafkaTemplate.send("demo-topic", msg);
        return "sent: " + msg;
    }

    // 读消息：GET http://localhost/redis/count 查看已消费数
    @GetMapping("/count")
    public Long count() {
        return redis.opsForValue().increment("total", 0);
    }

    // Kafka 消费端
    @KafkaListener(topics = "demo-topic")
    public void listen(String msg) {
        redis.opsForValue().increment("total");
        System.out.println(">>> consumed: " + msg);
    }
}
