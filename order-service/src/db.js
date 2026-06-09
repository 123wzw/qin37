const { Pool } = require('pg');

const pool = new Pool({
  host: process.env.DB_HOST || 'localhost',
  port: process.env.DB_PORT || 5432,
  user: process.env.DB_USER || 'postgres',
  password: process.env.DB_PASSWORD || 'postgres',
  database: process.env.DB_NAME || 'order_db',
  connectionTimeoutMillis: 5000,
});

async function initDB() {
  const client = await pool.connect();
  try {
    await client.query(`
      CREATE TABLE IF NOT EXISTS orders (
        id VARCHAR(64) PRIMARY KEY,
        user_id VARCHAR(64) NOT NULL,
        product_id VARCHAR(64) NOT NULL,
        quantity INTEGER NOT NULL,
        amount DECIMAL(12,2) NOT NULL,
        status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
        cancel_reason VARCHAR(255),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
      )
    `);
    
    await client.query(`
      CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status)
    `);
    
    console.log('Orders table initialized');
  } finally {
    client.release();
  }
}

async function createOrder(orderId, userId, productId, quantity, amount) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    
    const existing = await client.query('SELECT id, status FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    
    if (existing.rows.length > 0) {
      await client.query('COMMIT');
      return {
        id: existing.rows[0].id,
        status: existing.rows[0].status,
        isDuplicate: true,
      };
    }
    
    const result = await client.query(
      `INSERT INTO orders (id, user_id, product_id, quantity, amount, status)
       VALUES ($1, $2, $3, $4, $5, 'CREATED')
       RETURNING id, status, created_at`,
      [orderId, userId, productId, quantity, amount]
    );
    
    await client.query('COMMIT');
    return { ...result.rows[0], isDuplicate: false };
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

async function cancelOrder(orderId, reason) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    
    const existing = await client.query(
      'SELECT id, status FROM orders WHERE id = $1 FOR UPDATE',
      [orderId]
    );
    
    if (existing.rows.length === 0) {
      await client.query('ROLLBACK');
      return { success: false, message: 'Order not found' };
    }
    
    const currentStatus = existing.rows[0].status;
    
    if (currentStatus === 'CANCELLED') {
      await client.query('COMMIT');
      return { success: true, message: 'Order already cancelled', isDuplicate: true };
    }
    
    if (currentStatus === 'COMPLETED' || currentStatus === 'SHIPPED') {
      await client.query('ROLLBACK');
      return { success: false, message: `Cannot cancel order with status ${currentStatus}` };
    }
    
    await client.query(
      `UPDATE orders 
       SET status = 'CANCELLED', 
           cancel_reason = $1,
           updated_at = CURRENT_TIMESTAMP
       WHERE id = $2`,
      [reason, orderId]
    );
    
    await client.query('COMMIT');
    return { success: true, message: 'Order cancelled successfully', isDuplicate: false };
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

async function getOrder(orderId) {
  const result = await pool.query(
    `SELECT id, user_id, product_id, quantity, amount, status, cancel_reason, created_at, updated_at
     FROM orders WHERE id = $1`,
    [orderId]
  );
  return result.rows[0] || null;
}

async function updateOrderStatus(orderId, status) {
  const result = await pool.query(
    `UPDATE orders SET status = $1, updated_at = CURRENT_TIMESTAMP
     WHERE id = $2
     RETURNING id, status`,
    [status, orderId]
  );
  return result.rowCount > 0;
}

module.exports = {
  pool,
  initDB,
  createOrder,
  cancelOrder,
  getOrder,
  updateOrderStatus,
};
