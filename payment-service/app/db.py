import os
from datetime import datetime
from pymongo import MongoClient
from pymongo.collection import Collection
from bson.objectid import ObjectId

def get_db_config():
    return {
        'host': os.getenv('DB_HOST', 'localhost'),
        'port': int(os.getenv('DB_PORT', '27017')),
        'user': os.getenv('DB_USER', ''),
        'password': os.getenv('DB_PASSWORD', ''),
        'name': os.getenv('DB_NAME', 'payment_db'),
    }

def init_db() -> Collection:
    cfg = get_db_config()
    
    if cfg['user'] and cfg['password']:
        uri = f"mongodb://{cfg['user']}:{cfg['password']}@{cfg['host']}:{cfg['port']}"
    else:
        uri = f"mongodb://{cfg['host']}:{cfg['port']}"
    
    client = MongoClient(uri)
    db = client[cfg['name']]
    payments = db['payments']
    
    payments.create_index('payment_id', unique=True)
    payments.create_index('order_id')
    print('Payments collection initialized')
    
    return payments

def process_payment(payments: Collection, payment_id: str, order_id: str, 
                    user_id: str, amount: float, payment_method: str,
                    should_fail: bool = False) -> dict:
    import uuid
    
    existing = payments.find_one({'payment_id': payment_id})
    if existing:
        return {
            'success': existing['status'] == 'SUCCESS',
            'payment_id': payment_id,
            'status': existing['status'],
            'message': f"Payment already processed with status {existing['status']}",
            'transaction_id': existing.get('transaction_id'),
            'is_duplicate': True
        }
    
    if should_fail:
        payment = {
            'payment_id': payment_id,
            'order_id': order_id,
            'user_id': user_id,
            'amount': amount,
            'payment_method': payment_method,
            'status': 'FAILED',
            'transaction_id': None,
            'created_at': datetime.utcnow().isoformat(),
            'error_message': 'Payment declined by mock processor'
        }
        payments.insert_one(payment)
        return {
            'success': False,
            'payment_id': payment_id,
            'status': 'FAILED',
            'message': 'Payment declined by mock processor',
            'transaction_id': None,
            'is_duplicate': False
        }
    
    transaction_id = str(uuid.uuid4())
    payment = {
        'payment_id': payment_id,
        'order_id': order_id,
        'user_id': user_id,
        'amount': amount,
        'payment_method': payment_method,
        'status': 'SUCCESS',
        'transaction_id': transaction_id,
        'created_at': datetime.utcnow().isoformat()
    }
    payments.insert_one(payment)
    
    return {
        'success': True,
        'payment_id': payment_id,
        'status': 'SUCCESS',
        'message': 'Payment processed successfully',
        'transaction_id': transaction_id,
        'is_duplicate': False
    }

def refund_payment(payments: Collection, payment_id: str, reason: str) -> dict:
    result = payments.find_one({'payment_id': payment_id})
    if not result:
        return {'success': False, 'message': 'Payment not found'}
    
    if result['status'] == 'REFUNDED':
        return {'success': True, 'message': 'Payment already refunded'}
    
    if result['status'] != 'SUCCESS':
        return {'success': False, 'message': f"Cannot refund payment with status {result['status']}"}
    
    payments.update_one(
        {'payment_id': payment_id},
        {'$set': {
            'status': 'REFUNDED',
            'refund_reason': reason,
            'refunded_at': datetime.utcnow().isoformat()
        }}
    )
    
    return {'success': True, 'message': 'Payment refunded successfully'}

def get_payment_status(payments: Collection, payment_id: str) -> dict:
    result = payments.find_one({'payment_id': payment_id})
    if not result:
        return {'success': False, 'payment_id': payment_id, 'status': 'NOT_FOUND'}
    
    return {
        'success': True,
        'payment_id': result['payment_id'],
        'status': result['status'],
        'amount': result['amount'],
        'created_at': result['created_at']
    }
