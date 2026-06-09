import os
import sys
import threading
import uvicorn
from dotenv import load_dotenv

load_dotenv()

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from app.db import init_db
from app.grpc_server import serve_grpc
from app.http_server import create_http_app


def main():
    payments = init_db()

    grpc_port = os.getenv("GRPC_PORT", "50053")
    http_port = int(os.getenv("HTTP_PORT", "8001"))

    grpc_server = serve_grpc(payments, grpc_port)

    app = create_http_app(payments)

    http_thread = threading.Thread(
        target=uvicorn.run,
        args=(app,),
        kwargs={"host": "0.0.0.0", "port": http_port},
        daemon=True,
    )
    http_thread.start()

    print(f"Payment HTTP server running on port {http_port}")

    grpc_server.wait_for_termination()


if __name__ == "__main__":
    main()
