package com.shophero.flink.POJO;

import java.io.Serializable;

public class ProductInfo implements Serializable {

    private String productId;
    private String name;
    private String category;
    private Boolean active;
    private Double basePrice;

    public ProductInfo() {
    }

    public ProductInfo(String productId,
                       String name,
                       String category,
                       Boolean active,
                       Double basePrice) {
        this.productId = productId;
        this.name = name;
        this.category = category;
        this.active = active;
        this.basePrice = basePrice;
    }

    public String getProductId() {
        return productId;
    }

    public void setProductId(String productId) {
        this.productId = productId;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getCategory() {
        return category;
    }

    public void setCategory(String category) {
        this.category = category;
    }

    public Boolean getActive() {
        return active;
    }

    public void setActive(Boolean active) {
        this.active = active;
    }

    public Double getBasePrice() {
        return basePrice;
    }

    public void setBasePrice(Double basePrice) {
        this.basePrice = basePrice;
    }

    @Override
    public String toString() {
        return "ProductInfo{" +
                "productId='" + productId + '\'' +
                ", name='" + name + '\'' +
                ", category='" + category + '\'' +
                ", active=" + active +
                ", basePrice=" + basePrice +
                '}';
    }
}
