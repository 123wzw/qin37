const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const path = require('path');
const { createOrder, cancelOrder, getOrder } = require('./db');

const PROTO_PATH = path.join(__dirname, '../proto/order.proto');

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const orderProto = grpc.loadPackageDefinition(packageDefinition).order;

async function createOrderHandler(call, callback) {
  try {
    const { order_id, user_id, product_id, quantity, amount } = call.request;
    const order = await createOrder(order_id, user_id, product_id, quantity, amount);
    callback(null, {
      success: true,
      order_id: order.id,
      status: order.status,
      message: 'Order created successfully',
    });
  } catch (error) {
    console.error('Create order error:', error);
    callback(null, {
      success: false,
      order_id: call.request.order_id,
      status: 'FAILED',
      message: error.message,
    });
  }
}

async function cancelOrderHandler(call, callback) {
  try {
    const { order_id, reason } = call.request;
    const result = await cancelOrder(order_id, reason);
    callback(null, {
      success: result.success,
      message: result.message,
    });
  } catch (error) {
    console.error('Cancel order error:', error);
    callback(null, {
      success: false,
      message: error.message,
    });
  }
}

async function getOrderHandler(call, callback) {
  try {
    const { order_id } = call.request;
    const order = await getOrder(order_id);
    if (order) {
      callback(null, {
        success: true,
        order_id: order.id,
        user_id: order.user_id,
        product_id: order.product_id,
        quantity: parseInt(order.quantity),
        amount: parseFloat(order.amount),
        status: order.status,
        created_at: order.created_at.toISOString(),
      });
    } else {
      callback(null, {
        success: false,
        order_id: order_id,
        status: 'NOT_FOUND',
      });
    }
  } catch (error) {
    console.error('Get order error:', error);
    callback(error);
  }
}

function startGRPCServer(port) {
  const server = new grpc.Server();
  server.addService(orderProto.OrderService.service, {
    CreateOrder: createOrderHandler,
    CancelOrder: cancelOrderHandler,
    GetOrder: getOrderHandler,
  });
  server.bindAsync(`0.0.0.0:${port}`, grpc.ServerCredentials.createInsecure(), (err, port) => {
    if (err) {
      console.error('gRPC server bind error:', err);
      return;
    }
    console.log(`Order gRPC server running on port ${port}`);
  });
  return server;
}

module.exports = {
  startGRPCServer,
  orderProto,
};
