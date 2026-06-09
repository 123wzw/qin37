require('dotenv').config();
const { initDB } = require('./db');
const { startGRPCServer } = require('./grpc-server');
const { createHTTPServer } = require('./http-server');

const PORT = process.env.PORT || 3001;
const GRPC_PORT = process.env.GRPC_PORT || 50051;

async function main() {
  try {
    await initDB();

    startGRPCServer(GRPC_PORT);

    const app = createHTTPServer();
    app.listen(PORT, () => {
      console.log(`Order HTTP server running on port ${PORT}`);
    });
  } catch (error) {
    console.error('Failed to start order service:', error);
    process.exit(1);
  }
}

main();
