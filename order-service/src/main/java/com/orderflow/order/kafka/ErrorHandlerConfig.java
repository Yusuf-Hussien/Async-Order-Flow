package com.orderflow.order.kafka;

import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.DeserializationException;

@Configuration
public class ErrorHandlerConfig {

    /**
     * Declares the error handler bean and also wires it into the container factory.
     * The factory bean is defined in KafkaConfig; here we post-configure it after the
     * error handler is ready.
     */
    @Autowired
    public void configureErrorHandler(
            ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory,
            KafkaTemplate<String, Object> template) {

        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(record.topic() + ".dlq", record.partition()));

        var backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(1_000L);
        backOff.setMultiplier(5.0);
        backOff.setMaxInterval(30_000L);

        var handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(
                IllegalArgumentException.class,
                DeserializationException.class);

        kafkaListenerContainerFactory.setCommonErrorHandler(handler);
    }
}
