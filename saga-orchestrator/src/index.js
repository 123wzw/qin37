require('dotenv').config();
const SagaManager = require('./saga/manager');
const { createHTTPServer } = require('./http-server');

const PORT = process.env.HTTP_PORT || 3000;

async function main() {
  try {
    const sagaManager = new SagaManager();
    await sagaManager.start();

    const app = createHTTPServer(sagaManager);
    
    app.listen(PORT, () => {
      console.log(`Saga orchestrator HTTP server running on port ${PORT}`);
      console.log(`Dashboard: http://localhost:${PORT}/dashboard`);
    });

    const shutdown = async () => {
      console.log('\nShutting down...');
      await sagaManager.stop();
      process.exit(0);
    };

    process.on('SIGINT', shutdown);
    process.on('SIGTERM', shutdown);
  } catch (error) {
    console.error('Failed to start saga orchestrator:', error);
    process.exit(1);
  }
}

main();
