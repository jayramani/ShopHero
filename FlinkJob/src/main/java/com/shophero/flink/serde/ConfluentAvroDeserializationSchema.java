package com.shophero.flink.serde;

import io.confluent.kafka.serializers.AbstractKafkaAvroSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.avro.specific.SpecificRecord;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

public class ConfluentAvroDeserializationSchema<T extends SpecificRecord>
        implements DeserializationSchema<T> {

    private final Class<T> targetType;
    private final String topic;
    private final String schemaRegistryUrl;

    private transient KafkaAvroDeserializer deserializer;

    public ConfluentAvroDeserializationSchema(Class<T> targetType,
                                              String topic,
                                              String schemaRegistryUrl) {
        this.targetType = targetType;
        this.topic = topic;
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    @Override
    public void open(InitializationContext context) {
        Map<String, Object> props = new HashMap<>();
        props.put(AbstractKafkaAvroSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);

        this.deserializer = new KafkaAvroDeserializer();
        this.deserializer.configure(props, false); // false = value
    }

    @Override
    public T deserialize(byte[] message) throws IOException {
        if (message == null) {
            return null;
        }
        Object obj = deserializer.deserialize(topic, message);
        return targetType.cast(obj);
    }

    @Override
    public boolean isEndOfStream(T nextElement) {
        return false;
    }

    @Override
    public TypeInformation<T> getProducedType() {
        // IMPORTANT: no Types.POJO(...) here
        return TypeInformation.of(targetType);
    }
}
