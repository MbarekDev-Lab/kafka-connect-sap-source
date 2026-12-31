package io.github.mbarekdevlab.kafka.consumer;

import java.time.Duration;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

public final class ConsumerApp {
  private static final String KAFKA_HOST = "localhost:9092";
  private static final String TOPIC = "fancy-topic";
  private static final String GROUP_NAME = "consumer-group1";
  private static final DateTimeFormatter TIME_FORMAT = DateTimeFormatter.ofPattern("ss:SSS");

  private ConsumerApp() {}

  public static void main(String[] args) throws InterruptedException {
    Properties props = new Properties();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_HOST);
    props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_NAME);
    Random random = new Random();

    try (KafkaConsumer<String, String> consumer =
        new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer())) {
      Thread mainThread = Thread.currentThread();
      Runtime.getRuntime()
          .addShutdownHook(
              new Thread(
                  () -> {
                    consumer.wakeup();
                    try {
                      mainThread.join();
                    } catch (InterruptedException ignored) {
                      Thread.currentThread().interrupt();
                    }
                  }));

      consumer.subscribe(List.of(TOPIC));
      System.out.println("Listening to topic " + TOPIC + "...");

      try {
        while (true) {
          for (ConsumerRecord<String, String> msg : consumer.poll(Duration.ofSeconds(10))) {
            System.out.printf(
                "Consumed message: %s partition %d at %s%n",
                msg.value(), msg.partition(), LocalTime.now().format(TIME_FORMAT));
            Thread.sleep(random.nextInt(100));
          }
        }
      } catch (WakeupException ignored) {
        System.out.println("Shutting down consumer...");
      }
    }
  }
}
