package com.shophero.flink;

import com.shophero.avro.DltOrder;
import com.shophero.avro.EnrichedOrder;
import com.shophero.avro.Order;
import com.shophero.flink.POJO.ProductInfo;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

public class OrderValidationAndEnrichmentFunction
        extends BroadcastProcessFunction<Order, ProductInfo, EnrichedOrder> {

    private final MapStateDescriptor<String, ProductInfo> productsStateDesc;
    private final OutputTag<DltOrder> dltTag;

    public OrderValidationAndEnrichmentFunction(MapStateDescriptor<String, ProductInfo> productsStateDesc,
                                                OutputTag<DltOrder> dltTag) {
        this.productsStateDesc = productsStateDesc;
        this.dltTag = dltTag;
    }

    @Override
    public void processBroadcastElement(ProductInfo product,
                                        Context ctx,
                                        Collector<EnrichedOrder> out) throws Exception {
        BroadcastState<String, ProductInfo> state = ctx.getBroadcastState(productsStateDesc);
        String productId = product.getProductId();
        if (productId != null) {
            state.put(productId, product);
            System.out.println("PRODUCT_UPDATE: " + productId + " -> " + product);
        }
    }

    @Override
    public void processElement(Order order,
                               ReadOnlyContext ctx,
                               Collector<EnrichedOrder> out) throws Exception {

        ReadOnlyBroadcastState<String, ProductInfo> state =
                ctx.getBroadcastState(productsStateDesc);

        String productId = order.getProductId().toString();
        List<String> errors = new ArrayList<>();

        ProductInfo product = null;
        if (state.contains(productId)) {
            product = state.get(productId);
            Boolean active = product.getActive();
            if (active != null && !active) {
                errors.add("INACTIVE_PRODUCT");
            }
        } else {
            errors.add("INVALID_PRODUCT_ID");
        }

        int quantity = order.getQuantity();
        if (quantity <= 0) {
            errors.add("NON_POSITIVE_QUANTITY");
        }

        double price = order.getPrice();
        if (price <= 0.0) {
            errors.add("NON_POSITIVE_PRICE");
        }

        // Types from Order Avro (strings / timestamp)
        CharSequence orderId = order.getOrderId();
        CharSequence customerId = order.getCustomerId();
        CharSequence currency = order.getCurrency();
        Instant orderTs = order.getOrderTs();   // logicalType: timestamp-millis

        if (!errors.isEmpty()) {
            // DLT record
            DltOrder dlt = DltOrder.newBuilder()
                    .setOrderId(orderId)
                    .setCustomerId(customerId)
                    .setProductId(productId)
                    .setQuantity(quantity)
                    .setPrice(price)
                    .setCurrency(currency)
                    .setOrderTs(orderTs)
                    .setErrorReason(String.join(",", errors))
                    .setErrorCode(null)
                    .build();

            ctx.output(dltTag, dlt);
        } else {
            // Enriched record
            String productName = product != null ? product.getName() : null;
            String productCategory = product != null ? product.getCategory() : null;
            Double basePrice = product != null ? product.getBasePrice() : null;
            Boolean active = product != null ? product.getActive() : null;

            double productBasePrice = basePrice != null ? basePrice : price;
            boolean productActive = active != null ? active : true;

            EnrichedOrder enriched = EnrichedOrder.newBuilder()
                    .setOrderId(orderId)
                    .setCustomerId(customerId)
                    .setProductId(productId)
                    .setQuantity(quantity)
                    .setPrice(price)
                    .setCurrency(currency)
                    .setOrderTs(orderTs)
                    .setProductName(productName != null ? productName : "")
                    .setProductCategory(productCategory != null ? productCategory : "")
                    .setProductBasePrice(productBasePrice)
                    .setProductActive(productActive)
                    .build();

            out.collect(enriched);
        }
    }
}
