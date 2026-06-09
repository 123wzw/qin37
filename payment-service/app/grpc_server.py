from concurrent import futures
import os
import grpc
from pymongo.collection import Collection

from app import payment_pb2
from app import payment_pb2_grpc
from app.db import process_payment, refund_payment, get_payment_status


class PaymentService(payment_pb2_grpc.PaymentServiceServicer):
    def __init__(self, payments: Collection):
        self.payments = payments

    def ProcessPayment(self, request, context):
        should_fail = os.getenv('MOCK_PAYMENT_FAIL', 'false').lower() == 'true'
        result = process_payment(
            self.payments,
            payment_id=request.payment_id,
            order_id=request.order_id,
            user_id=request.user_id,
            amount=request.amount,
            payment_method=request.payment_method,
            should_fail=should_fail
        )
        return payment_pb2.ProcessPaymentResponse(
            success=result['success'],
            payment_id=result['payment_id'],
            status=result['status'],
            message=result['message'],
            transaction_id=result['transaction_id'] or ''
        )

    def RefundPayment(self, request, context):
        result = refund_payment(
            self.payments,
            payment_id=request.payment_id,
            reason=request.reason
        )
        return payment_pb2.RefundPaymentResponse(
            success=result['success'],
            message=result['message']
        )

    def GetPaymentStatus(self, request, context):
        result = get_payment_status(self.payments, request.payment_id)
        return payment_pb2.GetPaymentStatusResponse(
            success=result['success'],
            payment_id=result['payment_id'],
            status=result['status'],
            amount=result.get('amount', 0.0),
            created_at=result.get('created_at', '')
        )


def serve_grpc(payments: Collection, port: str):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    payment_pb2_grpc.add_PaymentServiceServicer_to_server(
        PaymentService(payments), server
    )
    server.add_insecure_port(f'[::]:{port}')
    server.start()
    print(f'Payment gRPC server running on port {port}')
    return server
