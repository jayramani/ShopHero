package com.shophero.flink;

import com.shophero.avro.DltOrder;
import com.shophero.avro.EnrichedOrder;
import com.shophero.avro.Order;
import com.shophero.flink.POJO.ProductInfo;
import com.shophero.flink.serde.ConfluentAvroDeserializationSchema;
import com.shophero.flink.serde.ConfluentAvroSerializationSchema;
import com.shophero.flink.serde.GenericProductDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.OutputTag;

public class OrderGuardrailJob {

    public static void main(String[] args) throws Exception {

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        String bootstrapServers = "kafka-east:29092";
        String schemaRegistryUrl = "http://schema-registry-east:8081";

        String jaasConfig =
                "org.apache.kafka.common.security.plain.PlainLoginModule required " +
                        "username=\"flink\" password=\"flink-secret\";";

        // 1) orders source (Specific Avro)
        KafkaSource<Order> ordersSource = KafkaSource.<Order>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics("orders")
                .setGroupId("flink-order-guardrail")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(
                        new ConfluentAvroDeserializationSchema<>(
                                Order.class,
                                "orders",
                                schemaRegistryUrl
                        )
                )
                .build();

        DataStreamSource<Order> ordersStream =
                env.fromSource(ordersSource, WatermarkStrategy.noWatermarks(), "orders-source");

        // 2) products source (Generic Avro -> ProductInfo)
        KafkaSource<ProductInfo> productsSource = KafkaSource.<ProductInfo>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics("products")
                .setGroupId("flink-products-ref")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(
                        new GenericProductDeserializationSchema(
                                "products",
                                schemaRegistryUrl
                        )
                )
                .build();

        DataStreamSource<ProductInfo> productsStream =
                env.fromSource(productsSource, WatermarkStrategy.noWatermarks(), "products-source");

        // 3) Broadcast products
        MapStateDescriptor<String, ProductInfo> productsStateDesc =
                new MapStateDescriptor<>("products-state", String.class, ProductInfo.class);

        BroadcastStream<ProductInfo> productsBroadcast =
                productsStream.broadcast(productsStateDesc);

        // 4) Connect orders + broadcast products with side output for DLT
        OutputTag<DltOrder> dltTag = new OutputTag<DltOrder>("dlt-orders") {};

        BroadcastConnectedStream<Order, ProductInfo> connected =
                ordersStream.connect(productsBroadcast);

        SingleOutputStreamOperator<EnrichedOrder> enrichedStream =
                connected.process(new OrderValidationAndEnrichmentFunction(productsStateDesc, dltTag));

        DataStream<DltOrder> dltStream = enrichedStream.getSideOutput(dltTag);

        // Debug prints
        enrichedStream.print("ENRICHED");
        dltStream.print("DLT");

        // 5) Kafka sink: enriched-orders
        KafkaSink<EnrichedOrder> enrichedSink = KafkaSink.<EnrichedOrder>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.<EnrichedOrder>builder()
                                .setTopic("enriched-orders")
                                .setValueSerializationSchema(
                                        new ConfluentAvroSerializationSchema<>(
                                                "enriched-orders",
                                                schemaRegistryUrl
                                        )
                                )
                                .build()
                )
                // deliver guarantee left as default
                .build();

        enrichedStream.sinkTo(enrichedSink);

        // 6) Kafka sink: dlt-orders
        KafkaSink<DltOrder> dltSink = KafkaSink.<DltOrder>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.<DltOrder>builder()
                                .setTopic("dlt-orders")
                                .setValueSerializationSchema(
                                        new ConfluentAvroSerializationSchema<>(
                                                "dlt-orders",
                                                schemaRegistryUrl
                                        )
                                )
                                .build()
                )
                .build();

        dltStream.sinkTo(dltSink);

        env.execute("ShopHero Order Guardrail Job (validation + enrichment -> Kafka)");
    }
}
