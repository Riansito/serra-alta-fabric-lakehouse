-- ============================================================================
-- Serra Alta Coffee Co. - OLTP Source Schema (PostgreSQL / Neon)
-- 9 normalized tables (3FN) designed for incremental extraction to MS Fabric
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS public;

-- Drop in reverse dependency order for clean re-runs if needed
DROP TABLE IF EXISTS payments CASCADE;
DROP TABLE IF EXISTS order_items CASCADE;
DROP TABLE IF EXISTS orders CASCADE;
DROP TABLE IF EXISTS subscriptions CASCADE;
DROP TABLE IF EXISTS subscription_plans CASCADE;
DROP TABLE IF EXISTS customers CASCADE;
DROP TABLE IF EXISTS stores CASCADE;
DROP TABLE IF EXISTS products CASCADE;
DROP TABLE IF EXISTS farms CASCADE;

-- 1. Fazendas produtoras de café (fornecedores)
CREATE TABLE farms (
    farm_id          SERIAL PRIMARY KEY,
    farm_name        VARCHAR(150) NOT NULL,
    region           VARCHAR(100) NOT NULL,
    state            VARCHAR(40)  NOT NULL,
    altitude_meters  INT,
    certification    VARCHAR(80),
    created_at       TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at       TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 2. Catálogo de produtos (grãos, cápsulas e acessórios)
CREATE TABLE products (
    product_id    SERIAL PRIMARY KEY,
    farm_id       INT            REFERENCES farms(farm_id), -- NULL para acessórios
    sku           VARCHAR(40)    UNIQUE NOT NULL,
    product_name  VARCHAR(180)   NOT NULL,
    category      VARCHAR(60)    NOT NULL,
    roast_level   VARCHAR(40),                              -- NULL para acessórios
    weight_grams  INT,
    unit_cost     NUMERIC(10, 2) NOT NULL,
    list_price    NUMERIC(10, 2) NOT NULL,
    is_active     BOOLEAN        NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at    TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 3. Lojas físicas e canais digitais
CREATE TABLE stores (
    store_id    SERIAL PRIMARY KEY,
    store_code  VARCHAR(30)  UNIQUE NOT NULL,
    store_name  VARCHAR(120) NOT NULL,
    channel     VARCHAR(40)  NOT NULL,
    city        VARCHAR(80),
    state       VARCHAR(40),
    opened_at   DATE         NOT NULL,
    updated_at  TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 4. Clientes (B2C e Cafeterias B2B)
CREATE TABLE customers (
    customer_id       SERIAL PRIMARY KEY,
    full_name         VARCHAR(160) NOT NULL,
    email             VARCHAR(180),
    birth_date        DATE,
    city              VARCHAR(100),
    state             VARCHAR(40),
    customer_segment  VARCHAR(40)  NOT NULL,
    created_at        TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at        TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 5. Planos do Clube de Assinatura
CREATE TABLE subscription_plans (
    plan_id            SERIAL PRIMARY KEY,
    plan_name          VARCHAR(100)   NOT NULL,
    billing_cycle      VARCHAR(30)    NOT NULL,
    monthly_price      NUMERIC(10, 2) NOT NULL,
    bags_per_delivery  INT            NOT NULL,
    is_active          BOOLEAN        NOT NULL DEFAULT TRUE,
    updated_at         TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 6. Assinaturas dos clientes
CREATE TABLE subscriptions (
    subscription_id  SERIAL PRIMARY KEY,
    customer_id      INT         NOT NULL REFERENCES customers(customer_id),
    plan_id          INT         NOT NULL REFERENCES subscription_plans(plan_id),
    status           VARCHAR(30) NOT NULL,
    started_at       DATE        NOT NULL,
    cancelled_at     DATE,
    created_at       TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at       TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 7. Pedidos (avulsos e recorrentes de assinatura)
CREATE TABLE orders (
    order_id         SERIAL PRIMARY KEY,
    customer_id      INT         NOT NULL REFERENCES customers(customer_id),
    store_id         INT         NOT NULL REFERENCES stores(store_id),
    subscription_id  INT         REFERENCES subscriptions(subscription_id),
    order_status     VARCHAR(30) NOT NULL,
    order_date       TIMESTAMP   NOT NULL,
    updated_at       TIMESTAMP   NOT NULL
);

-- 8. Itens dos pedidos
CREATE TABLE order_items (
    order_item_id    SERIAL PRIMARY KEY,
    order_id         INT            NOT NULL REFERENCES orders(order_id),
    product_id       INT            NOT NULL REFERENCES products(product_id),
    quantity         INT            NOT NULL,
    unit_price       NUMERIC(10, 2) NOT NULL,
    discount_amount  NUMERIC(10, 2),
    updated_at       TIMESTAMP      NOT NULL
);

-- 9. Pagamentos
CREATE TABLE payments (
    payment_id      SERIAL PRIMARY KEY,
    order_id        INT            NOT NULL REFERENCES orders(order_id),
    payment_method  VARCHAR(40)    NOT NULL,
    installments    INT            NOT NULL,
    amount          NUMERIC(10, 2) NOT NULL,
    gateway_fee     NUMERIC(10, 2) NOT NULL,
    payment_status  VARCHAR(30)    NOT NULL,
    paid_at         TIMESTAMP,
    updated_at      TIMESTAMP      NOT NULL
);

-- Índices em updated_at para otimizar extrações incrementais (watermark)
CREATE INDEX idx_farms_updated_at              ON farms(updated_at);
CREATE INDEX idx_products_updated_at           ON products(updated_at);
CREATE INDEX idx_stores_updated_at             ON stores(updated_at);
CREATE INDEX idx_customers_updated_at          ON customers(updated_at);
CREATE INDEX idx_subscription_plans_updated_at ON subscription_plans(updated_at);
CREATE INDEX idx_subscriptions_updated_at      ON subscriptions(updated_at);
CREATE INDEX idx_orders_updated_at             ON orders(updated_at);
CREATE INDEX idx_order_items_updated_at        ON order_items(updated_at);
CREATE INDEX idx_payments_updated_at           ON payments(updated_at);
