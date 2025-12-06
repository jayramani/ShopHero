package com.shophero.flink.serde;

import com.shophero.flink.POJO.ProductInfo;
import io.confluent.kafka.serializers.AbstractKafkaAvroSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

public class GenericProductDeserializationSchema implements DeserializationSchema<ProductInfo> {

    private final String topic;
    private final String schemaRegistryUrl;

    private transient KafkaAvroDeserializer deserializer;

    public GenericProductDeserializationSchema(String topic, String schemaRegistryUrl) {
        this.topic = topic;
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    @Override
    public void open(InitializationContext context) {
        Map<String, Object> props = new HashMap<>();
        props.put(AbstractKafkaAvroSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, false);

        this.deserializer = new KafkaAvroDeserializer();
        this.deserializer.configure(props, false);
    }

    @Override
    public ProductInfo deserialize(byte[] message) throws IOException {
        if (message == null) {
            return null;
        }

        Object obj = deserializer.deserialize(topic, message);
        if (!(obj instanceof GenericRecord)) {
            throw new IOException("Expected GenericRecord but got: " + obj);
        }

        GenericRecord rec = (GenericRecord) obj;

        String productId = rec.get("product_id") != null ? rec.get("product_id").toString() : null;
        String name = rec.get("name") != null ? rec.get("name").toString() : null;
        String category = rec.get("category") != null ? rec.get("category").toString() : null;
        Boolean active = rec.get("active") != null ? (Boolean) rec.get("active") : null;
        Double basePrice = rec.get("base_price") != null ? (Double) rec.get("base_price") : null;

        return new ProductInfo(productId, name, category, active, basePrice);
    }

    @Override
    public boolean isEndOfStream(ProductInfo nextElement) {
        return false;
    }

    @Override
    public TypeInformation<ProductInfo> getProducedType() {
        return TypeInformation.of(ProductInfo.class);
    }
}
