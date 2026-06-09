const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const path = require('path');

const PROTO_DIR = path.join(__dirname, '../../proto');

const DEFAULT_TIMEOUT_MS = 10000;

function loadProto(filename, packageName) {
  const packageDefinition = protoLoader.loadSync(
    path.join(PROTO_DIR, filename),
    {
      keepCase: true,
      longs: String,
      enums: String,
      defaults: true,
      oneofs: true,
    }
  );
  return grpc.loadPackageDefinition(packageDefinition)[packageName];
}

const orderProto = loadProto('order.proto', 'order');
const inventoryProto = loadProto('inventory.proto', 'inventory');
const paymentProto = loadProto('payment.proto', 'payment');

function callWithTimeout(client, methodName, request, timeoutMs = DEFAULT_TIMEOUT_MS) {
  return new Promise((resolve, reject) => {
    const deadline = new Date(Date.now() + timeoutMs);
    const call = client[methodName](request, { deadline }, (err, response) => {
      if (err) {
        reject(err);
      } else {
        resolve(response);
      }
    });
  });
}

class OrderClient {
  constructor(host, port) {
    this.client = new orderProto.OrderService(
      `${host}:${port}`,
      grpc.credentials.createInsecure()
    );
  }

  createOrder(orderId, userId, productId, quantity, amount) {
    return callWithTimeout(this.client, 'CreateOrder', {
      order_id: orderId,
      user_id: userId,
      product_id: productId,
      quantity,
      amount,
    });
  }

  cancelOrder(orderId, reason) {
    return callWithTimeout(this.client, 'CancelOrder', {
      order_id: orderId,
      reason,
    });
  }

  getOrder(orderId) {
    return callWithTimeout(this.client, 'GetOrder', {
      order_id: orderId,
    });
  }
}

class InventoryClient {
  constructor(host, port) {
    this.client = new inventoryProto.InventoryService(
      `${host}:${port}`,
      grpc.credentials.createInsecure()
    );
  }

  deductStock(txnId, productId, quantity) {
    return callWithTimeout(this.client, 'DeductStock', {
      txn_id: txnId,
      product_id: productId,
      quantity,
    });
  }

  rollbackStock(txnId, productId, quantity) {
    return callWithTimeout(this.client, 'RollbackStock', {
      txn_id: txnId,
      product_id: productId,
      quantity,
    });
  }

  getStock(productId) {
    return callWithTimeout(this.client, 'GetStock', {
      product_id: productId,
    });
  }
}

class PaymentClient {
  constructor(host, port) {
    this.client = new paymentProto.PaymentService(
      `${host}:${port}`,
      grpc.credentials.createInsecure()
    );
  }

  processPayment(paymentId, orderId, userId, amount, paymentMethod) {
    return callWithTimeout(this.client, 'ProcessPayment', {
      payment_id: paymentId,
      order_id: orderId,
      user_id: userId,
      amount,
      payment_method: paymentMethod,
    });
  }

  refundPayment(paymentId, reason) {
    return callWithTimeout(this.client, 'RefundPayment', {
      payment_id: paymentId,
      reason,
    });
  }

  getPaymentStatus(paymentId) {
    return callWithTimeout(this.client, 'GetPaymentStatus', {
      payment_id: paymentId,
    });
  }
}

module.exports = {
  OrderClient,
  InventoryClient,
  PaymentClient,
  DEFAULT_TIMEOUT_MS,
};
