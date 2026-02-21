package com.thiru.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

public class consumerApp {
    public static void main(String[] args) {
        String bootStrapserver = "localhost:9092";
        String topic = "guvi.events";
        String groupId = "partion-guvi-v1";
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,bootStrapserver);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class);

        KafkaConsumer<String,String> kafkaConsumer = new KafkaConsumer<>(props);
        kafkaConsumer.subscribe(List.of(topic));

        Map<String,Integer> counts = new HashMap<>();

        while (true){
            ConsumerRecords<String,String>  consumerRecords = kafkaConsumer.poll(Duration.ofMillis(500));
            for(ConsumerRecord<String, String> record : consumerRecords){
                String key = record.key();
                String value = record.value();
                counts.put(key,counts.getOrDefault(key,0) + 1);
                System.out.println("Consumer partion"+record.partition()
                + "offset =" + record.offset()
                + "key" + key
                + "countforKey" + counts.get(key));
                System.out.println("value="+ value);
            }


        }
    }
}
