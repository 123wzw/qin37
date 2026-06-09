const express = require('express');
const { getOrder } = require('./db');

function createHTTPServer() {
  const app = express();
  app.use(express.json());

  app.get('/health', (req, res) => {
    res.json({ status: 'ok', service: 'order-service' });
  });

  app.get('/orders/:orderId', async (req, res) => {
    try {
      const order = await getOrder(req.params.orderId);
      if (order) {
        res.json({
          success: true,
          data: {
            id: order.id,
            user_id: order.user_id,
            product_id: order.product_id,
            quantity: parseInt(order.quantity),
            amount: parseFloat(order.amount),
            status: order.status,
            created_at: order.created_at,
          },
        });
      } else {
        res.status(404).json({ success: false, message: 'Order not found' });
      }
    } catch (error) {
      res.status(500).json({ success: false, message: error.message });
    }
  });

  return app;
}

module.exports = { createHTTPServer };
