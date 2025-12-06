CREATE TABLE IF NOT EXISTS products (
    product_id   VARCHAR(20) PRIMARY KEY,
    name         VARCHAR(255) NOT NULL,
    category     VARCHAR(100) NOT NULL,
    base_price   DOUBLE PRECISION NOT NULL,
    active       BOOLEAN NOT NULL DEFAULT TRUE
);

INSERT INTO products (product_id, name, category, base_price, active) VALUES
('P-100', 'Wireless Mouse',      'electronics', 19.99, TRUE),
('P-200', 'Mechanical Keyboard', 'electronics', 79.99, TRUE),
('P-300', 'Noise Cancelling Headphones', 'electronics', 149.99, TRUE),
('P-400', 'USB-C Hub',           'accessories', 39.99, TRUE)
ON CONFLICT (product_id) DO NOTHING;
