package com.thiru.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

public class producerApp extends KafkaProducer<String,String> {
    public producerApp(Map<String, Object> configs) {
        super(configs);
    }

    public static void main(String[] args) {
        String bootStrapserver = "localhost:9092";
        String topic = "guvi.events";
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,bootStrapserver);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,StringSerializer.class);

        KafkaProducer<String, String> kafkaProducer = new KafkaProducer<>(props);
        String[] courseIds = {"Java","React","DSA"};
        String[] studentIds = {"Nikhil","Thiru","Malini"};

        for(int i = 0; i < 15; i++){
            String key = courseIds[i % courseIds.length];
            String studentId = studentIds[i % studentIds.length];

            String value = "{" +
                     "\"eventId\":\"" + UUID.randomUUID() + "\", "
                    + "\"courseId\":\"" + key + "\", "
                    + "\"studentId\":\"" + studentId + "\", "
                    + "\"occuredAt\":\"" + Instant.now() + "\", "
                    + "}";

            ProducerRecord<String, String> producerRecord =  new ProducerRecord<>(topic,key,value);
            kafkaProducer.send(producerRecord,(RecordMetadata recordMetadata, Exception exception) ->{
                if(exception != null){
                    System.out.println("Error from consumer" +exception.getMessage());
                    return;
                }
                System.out.println("MetaData from "+key +" partion =" + recordMetadata.partition() + " offset=" +recordMetadata.offset());
            });

        }

        kafkaProducer.flush();
        kafkaProducer.close();
    }
}
