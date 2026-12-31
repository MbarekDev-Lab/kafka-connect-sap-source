package io.github.mbarekdevlab.kafka.producer;

import java.util.Properties;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

public final class ProducerApp {
  private static final String KAFKA_HOST = "localhost:9092";
  private static final String TOPIC = "fancy-topic";

  private ProducerApp() {}

  public static void main(String[] args) throws InterruptedException, ExecutionException {
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_HOST);

    try (KafkaProducer<String, String> producer =
        new KafkaProducer<>(props, new StringSerializer(), new StringSerializer())) {
      int i = 0;
      while (true) {
        String value = "message #" + i;
        // get() waits for the broker, like Sarama's SyncProducer
        RecordMetadata meta =
            producer.send(new ProducerRecord<>(TOPIC, Integer.toString(i), value)).get();
        System.out.printf(
            "Sent message: %s, partition: %d, offset: %d%n",
            value, meta.partition(), meta.offset());
        i++;
        Thread.sleep(1000L);
      }
    }
  }
}
