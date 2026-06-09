from fastapi import FastAPI
from pymongo.collection import Collection
from app.db import get_payment_status

def create_http_app(payments: Collection) -> FastAPI:
    app = FastAPI(title="Payment Service", version="1.0.0")

    @app.get("/health")
    async def health():
        return {"status": "ok", "service": "payment-service"}

    @app.get("/payments/{payment_id}")
    async def get_payment(payment_id: str):
        result = get_payment_status(payments, payment_id)
        if result["success"]:
            return {"success": True, "data": result}
        else:
            return {"success": False, "message": "Payment not found"}

    return app
