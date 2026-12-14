-- Skema Database E-Commerce Terdistribusi (DDBMS)
-- Dijalankan otomatis pada setiap shard PostgreSQL

CREATE TABLE IF NOT EXISTS customers (
  id INT PRIMARY KEY,
  name TEXT NOT NULL,
  region TEXT NOT NULL,
  created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS accounts (
  customer_id INT PRIMARY KEY REFERENCES customers(id) ON DELETE CASCADE,
  balance NUMERIC(14, 2) NOT NULL DEFAULT 1000 CHECK (balance >= 0)
);

CREATE TABLE IF NOT EXISTS products (
  id INT PRIMARY KEY,
  name TEXT NOT NULL,
  price NUMERIC(14, 2) NOT NULL CHECK (price >= 0)
);

CREATE TABLE IF NOT EXISTS orders (
  id SERIAL PRIMARY KEY,
  customer_id INT NOT NULL REFERENCES customers(id) ON DELETE CASCADE,
  product_id INT NOT NULL REFERENCES products(id),
  qty INT NOT NULL CHECK (qty > 0),
  created_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_customer_id ON orders(customer_id);
