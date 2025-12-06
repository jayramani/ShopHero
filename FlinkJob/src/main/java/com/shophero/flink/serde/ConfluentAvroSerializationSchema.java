package com.shophero.flink.serde;

import io.confluent.kafka.serializers.AbstractKafkaAvroSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig;
import org.apache.avro.specific.SpecificRecord;
import org.apache.flink.api.common.serialization.SerializationSchema;

import java.util.HashMap;
import java.util.Map;

public class ConfluentAvroSerializationSchema<T extends SpecificRecord>
        implements SerializationSchema<T> {

    private final String topic;
    private final String schemaRegistryUrl;

    private transient KafkaAvroSerializer serializer;

    public ConfluentAvroSerializationSchema(String topic, String schemaRegistryUrl) {
        this.topic = topic;
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    @Override
    public void open(InitializationContext context) {
        Map<String, Object> props = new HashMap<>();
        props.put(AbstractKafkaAvroSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        props.put(KafkaAvroSerializerConfig.AUTO_REGISTER_SCHEMAS, true);

        this.serializer = new KafkaAvroSerializer();
        this.serializer.configure(props, false); // false = value
    }

    @Override
    public byte[] serialize(T element) {
        if (element == null) {
            return null;
        }
        return serializer.serialize(topic, element);
    }
}
