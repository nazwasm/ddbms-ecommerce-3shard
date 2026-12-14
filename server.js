const express = require('express');
const crypto = require('crypto');
const path = require('path');
const { Pool } = require('pg');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// Konfigurasi jumlah shard aktif: 1, 2, atau 3 (default: 3)
const SHARD_COUNT = Math.min(3, Math.max(1, Number(process.env.SHARD_COUNT || 3)));
const PORT = Number(process.env.PORT || 3000);
const ALL_PORTS = [5433, 5434, 5435];

const shards = ALL_PORTS.slice(0, SHARD_COUNT).map((port, index) => {
  const pool = new Pool({
    host: process.env.DB_HOST || 'localhost',
    port,
    user: process.env.DB_USER || 'postgres',
    password: process.env.DB_PASSWORD || 'secret',
    database: process.env.DB_NAME || 'shop',
    max: 25,
    connectionTimeoutMillis: 2000,
    query_timeout: 5000
  });
  pool.on('error', (err) => {
    console.error(`[Shard ${index}] Pool error:`, err.message);
  });
  return pool;
});

// Fungsi Hash Sharding (MD5 -> 32-bit integer mod SHARD_COUNT)
function h32(key) {
  return parseInt(
    crypto.createHash('md5').update(String(key)).digest('hex').slice(0, 8),
    16
  );
}

function getShardIndex(key) {
  return h32(key) % shards.length;
}

// Helper async handler
const h = (fn) => (req, res, next) => Promise.resolve(fn(req, res, next)).catch(next);

// ============================================================
// Two-Phase Commit (2PC) Coordinator
// ============================================================
async function twoPhaseCommit(participants) {
  const txBase = `tx_${Date.now()}_${crypto.randomBytes(3).toString('hex')}`;
  const prepared = [];

  try {
    // FASE 1: PREPARE pada seluruh partisipan
    for (const p of participants) {
      const gid = `${txBase}_s${p.shardIdx}`;
      const client = await p.pool.connect();
      try {
        await client.query('BEGIN');
        await p.fn(client);
        await client.query(`PREPARE TRANSACTION '${gid}'`);
        prepared.push({ shardIdx: p.shardIdx, pool: p.pool, gid });
      } catch (err) {
        try {
          await client.query('ROLLBACK');
        } catch (_) {}
        throw err;
      } finally {
        client.release();
      }
    }

    // Opsional: jeda sebelum commit untuk simulasi coordinator crash (in-doubt)
    const delay = Number(process.env.COMMIT_DELAY || 0);
    if (delay > 0) {
      console.log(`[2PC] Semua partisipan PREPARED (${prepared.map((p) => p.gid).join(', ')}). Menunggu ${delay}ms sebelum COMMIT...`);
      await new Promise((resolve) => setTimeout(resolve, delay));
    }

    // FASE 2: COMMIT PREPARED pada seluruh partisipan
    for (const p of prepared) {
      await p.pool.query(`COMMIT PREPARED '${p.gid}'`);
    }

    return prepared.map((p) => ({ shard: p.shardIdx, gid: p.gid }));
  } catch (err) {
    // Voting NO atau error jaringan -> ROLLBACK semua yang sudah prepared
    for (const p of prepared) {
      try {
        await p.pool.query(`ROLLBACK PREPARED '${p.gid}'`);
      } catch (rbErr) {
        console.error(`[2PC] Gagal ROLLBACK PREPARED ${p.gid}:`, rbErr.message);
      }
    }
    throw err;
  }
}

// ============================================================
// 1. Health Check & Info Shard
// ============================================================
app.get('/health', h(async (req, res) => {
  const checks = await Promise.all(
    shards.map(async (db, idx) => {
      try {
        const r = await db.query('SHOW max_prepared_transactions;');
        return {
          shard: idx,
          port: ALL_PORTS[idx],
          status: 'up',
          max_prepared_transactions: Number(r.rows[0].max_prepared_transactions)
        };
      } catch (err) {
        return {
          shard: idx,
          port: ALL_PORTS[idx],
          status: 'down',
          error: err.message
        };
      }
    })
  );
  res.json({ shard_count: SHARD_COUNT, shards: checks });
}));

// ============================================================
// 2. Customers (Horizontal Sharding via Hash MD5)
// ============================================================
app.post('/customers', h(async (req, res) => {
  const { id, name, region, balance = 1000 } = req.body;
  if (!id || !name || !region) {
    return res.status(400).json({ error: 'Field id, name, dan region wajib diisi.' });
  }

  const idx = getShardIndex(id);
  const client = await shards[idx].connect();
  try {
    await client.query('BEGIN');
    const cRes = await client.query(
      'INSERT INTO customers (id, name, region) VALUES ($1, $2, $3) RETURNING *',
      [id, name, region]
    );
    const aRes = await client.query(
      'INSERT INTO accounts (customer_id, balance) VALUES ($1, $2) RETURNING balance',
      [id, balance]
    );
    await client.query('COMMIT');
    res.status(201).json({
      shard: idx,
      customer: cRes.rows[0],
      balance: Number(aRes.rows[0].balance)
    });
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}));

// Single-shard query (diuji oleh autocannon: /customers/7)
app.get('/customers/:id', h(async (req, res) => {
  const id = Number(req.params.id);
  if (Number.isNaN(id)) {
    return res.status(400).json({ error: 'ID pelanggan harus berupa angka.' });
  }
  const idx = getShardIndex(id);
  const r = await shards[idx].query(
    `SELECT c.id, c.name, c.region, a.balance
     FROM customers c
     JOIN accounts a ON a.customer_id = c.id
     WHERE c.id = $1`,
    [id]
  );
  if (r.rows.length === 0) {
    return res.status(404).json({ error: 'Pelanggan tidak ditemukan.', shard: idx });
  }
  res.json({
    shard: idx,
    ...r.rows[0],
    balance: Number(r.rows[0].balance)
  });
}));

// Scatter-gather query (diuji oleh autocannon: /customers)
app.get('/customers', h(async (req, res) => {
  const results = await Promise.allSettled(
    shards.map(async (db, idx) => {
      const r = await db.query(
        `SELECT c.id, c.name, c.region, a.balance
         FROM customers c
         JOIN accounts a ON a.customer_id = c.id
         ORDER BY c.id`
      );
      return r.rows.map((row) => ({
        shard: idx,
        ...row,
        balance: Number(row.balance)
      }));
    })
  );

  const data = [];
  const failed_shards = [];
  results.forEach((result, idx) => {
    if (result.status === 'fulfilled') {
      data.push(...result.value);
    } else {
      failed_shards.push({ shard: idx, error: result.reason.message });
    }
  });

  if (failed_shards.length === shards.length) {
    return res.status(503).json({ error: 'Semua shard tidak tersedia.', failed_shards });
  }

  data.sort((a, b) => a.id - b.id);
  res.json({
    shard_count: SHARD_COUNT,
    count: data.length,
    partial: failed_shards.length > 0,
    failed_shards,
    data
  });
}));

// ============================================================
// 3. Products (Full Replication + Failover Read + 2PC Write)
// ============================================================
// Replicated read dengan failover otomatis (diuji oleh autocannon: /products)
app.get('/products', h(async (req, res) => {
  const order = [...shards.keys()].sort(() => Math.random() - 0.5);
  let lastError = null;

  for (const idx of order) {
    try {
      const r = await shards[idx].query('SELECT id, name, price FROM products ORDER BY id');
      return res.json({
        served_by_shard: idx,
        count: r.rows.length,
        data: r.rows.map((p) => ({ ...p, price: Number(p.price) }))
      });
    } catch (err) {
      lastError = err;
    }
  }
  res.status(503).json({ error: 'Semua replika produk tidak tersedia.', detail: lastError?.message });
}));

// Replicated write secara atomik ke seluruh shard menggunakan 2PC (CP)
app.post('/products', h(async (req, res) => {
  const { id, name, price } = req.body;
  if (!id || !name || price === undefined) {
    return res.status(400).json({ error: 'Field id, name, dan price wajib diisi.' });
  }

  const participants = shards.map((pool, shardIdx) => ({
    shardIdx,
    pool,
    fn: async (client) => {
      await client.query(
        'INSERT INTO products (id, name, price) VALUES ($1, $2, $3)',
        [id, name, price]
      );
    }
  }));

  const committed = await twoPhaseCommit(participants);
  res.status(201).json({
    message: 'Produk berhasil direplikasi ke semua shard secara atomik (2PC).',
    product: { id, name, price: Number(price) },
    replicated_shards: committed.map((c) => c.shard)
  });
}));

// ============================================================
// 4. Orders (Co-located dengan Customers + Local JOIN ke Products)
// ============================================================
app.post('/orders', h(async (req, res) => {
  const { customer_id, product_id, qty = 1 } = req.body;
  if (!customer_id || !product_id || qty <= 0) {
    return res.status(400).json({ error: 'Field customer_id, product_id, dan qty (> 0) wajib diisi.' });
  }

  const idx = getShardIndex(customer_id);
  const r = await shards[idx].query(
    'INSERT INTO orders (customer_id, product_id, qty) VALUES ($1, $2, $3) RETURNING *',
    [customer_id, product_id, qty]
  );
  res.status(201).json({ shard: idx, order: r.rows[0] });
}));

app.get('/customers/:id/orders', h(async (req, res) => {
  const id = Number(req.params.id);
  const idx = getShardIndex(id);
  // Local JOIN pada satu shard karena products direplikasi penuh
  const r = await shards[idx].query(
    `SELECT o.id AS order_id, o.customer_id, p.name AS product_name,
            p.price, o.qty, (p.price * o.qty) AS total, o.created_at
     FROM orders o
     JOIN products p ON p.id = o.product_id
     WHERE o.customer_id = $1
     ORDER BY o.id DESC`,
    [id]
  );
  res.json({
    shard: idx,
    count: r.rows.length,
    orders: r.rows.map((row) => ({
      ...row,
      price: Number(row.price),
      total: Number(row.total)
    }))
  });
}));

// ============================================================
// 5. Statistik & Agregasi Lintas Shard (Map-Reduce)
// ============================================================
app.get('/stats', h(async (req, res) => {
  const perShard = await Promise.all(
    shards.map(async (db, idx) => {
      try {
        const [c, o, p] = await Promise.all([
          db.query('SELECT COUNT(*)::int AS n FROM customers'),
          db.query('SELECT COUNT(*)::int AS n FROM orders'),
          db.query('SELECT COUNT(*)::int AS n FROM products')
        ]);
        return {
          shard: idx,
          status: 'up',
          customers: c.rows[0].n,
          orders: o.rows[0].n,
          products: p.rows[0].n
        };
      } catch (err) {
        return { shard: idx, status: 'down', error: err.message };
      }
    })
  );
  res.json({ shard_count: SHARD_COUNT, shards: perShard });
}));

// Agregasi lintas shard: Total Saldo Global (Map-Reduce)
app.get('/total-balance', h(async (req, res) => {
  // Fase MAP: hitung SUM(balance) di setiap shard secara paralel
  const parts = await Promise.all(
    shards.map((db) => db.query('SELECT COALESCE(SUM(balance), 0) AS s FROM accounts'))
  );
  const perShard = parts.map((r) => Number(r.rows[0].s));
  // Fase REDUCE: jumlahkan hasil seluruh shard di koordinator
  const total = perShard.reduce((a, b) => a + b, 0);
  res.json({ shard_count: SHARD_COUNT, total, per_shard: perShard });
}));

// Agregasi lintas shard: Ringkasan Analitik E-Commerce (Map-Reduce)
app.get('/analytics/summary', h(async (req, res) => {
  const parts = await Promise.all(
    shards.map(async (db, idx) => {
      const [custRes, balRes, revRes] = await Promise.all([
        db.query('SELECT COUNT(*)::int AS total_customers FROM customers'),
        db.query('SELECT COALESCE(SUM(balance), 0) AS total_balance FROM accounts'),
        db.query(
          `SELECT COUNT(o.id)::int AS total_orders,
                  COALESCE(SUM(o.qty * p.price), 0) AS total_revenue
           FROM orders o
           JOIN products p ON p.id = o.product_id`
        )
      ]);
      return {
        shard: idx,
        customers: custRes.rows[0].total_customers,
        balance: Number(balRes.rows[0].total_balance),
        orders: revRes.rows[0].total_orders,
        revenue: Number(revRes.rows[0].total_revenue)
      };
    })
  );

  const summary = parts.reduce(
    (acc, cur) => ({
      total_customers: acc.total_customers + cur.customers,
      total_balance: acc.total_balance + cur.balance,
      total_orders: acc.total_orders + cur.orders,
      total_revenue: acc.total_revenue + cur.revenue
    }),
    { total_customers: 0, total_balance: 0, total_orders: 0, total_revenue: 0 }
  );

  res.json({ shard_count: SHARD_COUNT, summary, per_shard: parts });
}));

// ============================================================
// 6. Transaksi Lintas Shard: Transfer Saldo dengan 2PC
// ============================================================
app.post('/transfer', h(async (req, res) => {
  const fromId = Number(req.body.from);
  const toId = Number(req.body.to);
  const amount = Number(req.body.amount);

  if (!fromId || !toId || !amount || amount <= 0 || fromId === toId) {
    return res.status(400).json({
      error: 'Parameter from, to (berbeda), dan amount (> 0) harus valid.'
    });
  }

  const fromShard = getShardIndex(fromId);
  const toShard = getShardIndex(toId);

  // Kasus A: Pengirim dan penerima di shard yang sama (Local ACID Transaction)
  if (fromShard === toShard) {
    const client = await shards[fromShard].connect();
    try {
      await client.query('BEGIN');
      const debit = await client.query(
        'UPDATE accounts SET balance = balance - $1 WHERE customer_id = $2 AND balance >= $1 RETURNING balance',
        [amount, fromId]
      );
      if (debit.rowCount === 0) {
        throw Object.assign(new Error('Saldo pengirim tidak mencukupi atau akun tidak ditemukan.'), { status: 400 });
      }
      const credit = await client.query(
        'UPDATE accounts SET balance = balance + $1 WHERE customer_id = $2 RETURNING balance',
        [amount, toId]
      );
      if (credit.rowCount === 0) {
        throw Object.assign(new Error('Akun penerima tidak ditemukan.'), { status: 404 });
      }
      await client.query('COMMIT');
      return res.json({
        mode: 'local-transaction',
        shard: fromShard,
        from: { id: fromId, balance: Number(debit.rows[0].balance) },
        to: { id: toId, balance: Number(credit.rows[0].balance) },
        amount
      });
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  // Kasus B: Pengirim dan penerima di shard berbeda (Two-Phase Commit)
  const txResult = await twoPhaseCommit([
    {
      shardIdx: fromShard,
      pool: shards[fromShard],
      fn: async (client) => {
        const debit = await client.query(
          'UPDATE accounts SET balance = balance - $1 WHERE customer_id = $2 AND balance >= $1 RETURNING balance',
          [amount, fromId]
        );
        if (debit.rowCount === 0) {
          throw Object.assign(new Error('Voting NO: Saldo pengirim tidak mencukupi atau akun tidak ditemukan.'), { status: 400 });
        }
      }
    },
    {
      shardIdx: toShard,
      pool: shards[toShard],
      fn: async (client) => {
        const credit = await client.query(
          'UPDATE accounts SET balance = balance + $1 WHERE customer_id = $2 RETURNING balance',
          [amount, toId]
        );
        if (credit.rowCount === 0) {
          throw Object.assign(new Error('Voting NO: Akun penerima tidak ditemukan.'), { status: 404 });
        }
      }
    }
  ]);

  res.json({
    mode: 'two-phase-commit',
    from_shard: fromShard,
    to_shard: toShard,
    amount,
    transactions: txResult
  });
}));

// Global Error Handler
app.use((err, req, res, next) => {
  const status = err.status || (err.code === '23505' ? 409 : 500);
  res.status(status).json({
    error: err.message || 'Terjadi kesalahan pada server.',
    code: err.code || undefined
  });
});

app.listen(PORT, () => {
  console.log(`DDBMS E-Commerce berjalan di http://localhost:${PORT} dengan ${SHARD_COUNT} shard aktif (ports: ${ALL_PORTS.slice(0, SHARD_COUNT).join(', ')})`);
});
