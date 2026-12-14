const BASE = process.env.BASE_URL || 'http://localhost:3000';

const PRODUCTS = [
  { id: 1, name: 'Laptop Ultrabook 14"', price: 9000000 },
  { id: 2, name: 'Mouse Wireless Ergonomic', price: 150000 },
  { id: 3, name: 'Mechanical Keyboard TKL', price: 450000 },
  { id: 4, name: 'Monitor IPS 24 Inch', price: 1850000 },
  { id: 5, name: 'Headset Studio USB', price: 320000 }
];

const REGIONS = ['Jawa', 'Sumatera', 'Kalimantan', 'Sulawesi'];

async function post(path, body) {
  const res = await fetch(`${BASE}${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body)
  });
  const data = await res.json();
  if (!res.ok && res.status !== 409) {
    throw new Error(`POST ${path} gagal (${res.status}): ${JSON.stringify(data)}`);
  }
  return data;
}

(async () => {
  console.log('1. Mengisi 5 produk (replikasi 2PC ke semua shard)...');
  for (const p of PRODUCTS) {
    await post('/products', p);
  }

  console.log('2. Mengisi 100 pelanggan (hash sharding MD5, saldo awal 1000)...');
  for (let i = 1; i <= 100; i++) {
    await post('/customers', {
      id: i,
      name: `Pelanggan ${i}`,
      region: REGIONS[i % REGIONS.length],
      balance: 1000
    });
  }

  console.log('3. Mengisi 30 pesanan contoh (co-located dengan shard pelanggan)...');
  for (let i = 1; i <= 30; i++) {
    await post('/orders', {
      customer_id: i,
      product_id: (i % PRODUCTS.length) + 1,
      qty: (i % 3) + 1
    });
  }

  const stats = await (await fetch(`${BASE}/stats`)).json();
  const totalBal = await (await fetch(`${BASE}/total-balance`)).json();
  console.log('\n=== SEED SELESAI ===');
  console.log('Distribusi Shard:', JSON.stringify(stats, null, 2));
  console.log('Total Saldo Global:', JSON.stringify(totalBal));
})().catch((err) => {
  console.error('Seed gagal:', err.message);
  process.exit(1);
});
