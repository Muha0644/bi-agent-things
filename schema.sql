-- Star Schema: Online Retail Data Warehouse
-- Source: data/online_retail_II.csv
-- DB: PostgreSQL (Supabase)

-- ---------------------------------------------------------------------------
-- DIM_DATE: Date dimension
-- ---------------------------------------------------------------------------
CREATE TABLE dim_date (
    date_id    INTEGER PRIMARY KEY,       -- YYYYMMDD
    full_date  DATE NOT NULL,
    year       SMALLINT NOT NULL,
    quarter    SMALLINT NOT NULL,          -- 1-4
    month      SMALLINT NOT NULL,          -- 1-12
    day        SMALLINT NOT NULL,
    weekday    SMALLINT NOT NULL,          -- 0=Mon .. 6=Sun
    is_weekend BOOLEAN NOT NULL
);

-- ---------------------------------------------------------------------------
-- DIM_INVOICE: Invoice dimension
-- ---------------------------------------------------------------------------
CREATE TABLE dim_invoice (
    invoice_id     SERIAL PRIMARY KEY,
    invoice_no     VARCHAR(20) NOT NULL UNIQUE,    -- e.g. "536365", "C536379" (credit)
    is_credit_note BOOLEAN NOT NULL DEFAULT FALSE,
    date_id        INTEGER REFERENCES dim_date(date_id)
);

-- ---------------------------------------------------------------------------
-- DIM_PRODUCT: Product dimension
-- ---------------------------------------------------------------------------
CREATE TABLE dim_product (
    product_id  SERIAL PRIMARY KEY,
    stock_code  VARCHAR(20) NOT NULL UNIQUE,       -- original StockCode
    description TEXT                                -- original Description
);

-- ---------------------------------------------------------------------------
-- DIM_CUSTOMER: Customer dimension
-- ---------------------------------------------------------------------------
CREATE TABLE dim_customer (
    customer_id SERIAL PRIMARY KEY,
    customer_no INTEGER UNIQUE                     -- original "Customer ID"
);

-- ---------------------------------------------------------------------------
-- DIM_COUNTRY: Country dimension
-- ---------------------------------------------------------------------------
CREATE TABLE dim_country (
    country_id   SERIAL PRIMARY KEY,
    country_name VARCHAR(100) NOT NULL UNIQUE
);

-- ---------------------------------------------------------------------------
-- FACT_SALES: Sales fact table
-- ---------------------------------------------------------------------------
CREATE TABLE fact_sales (
    sale_id    BIGSERIAL PRIMARY KEY,
    invoice_id INTEGER NOT NULL REFERENCES dim_invoice(invoice_id),
    product_id INTEGER NOT NULL REFERENCES dim_product(product_id),
    customer_id INTEGER REFERENCES dim_customer(customer_id),   -- nullable
    country_id INTEGER REFERENCES dim_country(country_id),
    quantity   INTEGER NOT NULL,
    unit_price NUMERIC(10,2) NOT NULL,
    line_total NUMERIC(12,2) GENERATED ALWAYS AS (quantity * unit_price) STORED
);

-- Partial unique indexes for idempotent ETL (ON CONFLICT targets)
CREATE UNIQUE INDEX uq_fact_sales_line
    ON fact_sales (invoice_id, product_id, customer_id, quantity, unit_price)
    WHERE customer_id IS NOT NULL;

CREATE UNIQUE INDEX uq_fact_sales_line_null
    ON fact_sales (invoice_id, product_id, quantity, unit_price)
    WHERE customer_id IS NULL;

-- Performance indexes
CREATE INDEX idx_fact_sales_invoice  ON fact_sales(invoice_id);
CREATE INDEX idx_fact_sales_product  ON fact_sales(product_id);
CREATE INDEX idx_fact_sales_customer ON fact_sales(customer_id);
CREATE INDEX idx_fact_sales_country  ON fact_sales(country_id);

-- ---------------------------------------------------------------------------
-- Row counts (as of last ETL run)
--   fact_sales:   536,639
--   dim_invoice:   25,900
--   dim_product:    4,070
--   dim_customer:   4,372
--   dim_country:       38
--   dim_date:         305
-- ---------------------------------------------------------------------------
