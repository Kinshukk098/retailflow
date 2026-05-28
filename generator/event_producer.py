import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPIC_NAME = 'orders'

PRODUCTS = [
    {"name": "4K Smart TV",        "category": "Electronics", "base_price": 799.99},
    {"name": "Laptop Pro 15",       "category": "Electronics", "base_price": 1299.99},
    {"name": "Wireless Headphones", "category": "Electronics", "base_price": 199.99},
    {"name": "Running Shoes",       "category": "Clothing",    "base_price": 89.99},
    {"name": "Winter Jacket",       "category": "Clothing",    "base_price": 149.99},
    {"name": "Coffee Maker",        "category": "Appliances",  "base_price": 59.99},
    {"name": "Blender Pro",         "category": "Appliances",  "base_price": 79.99},
    {"name": "Yoga Mat",            "category": "Sports",      "base_price": 29.99},
    {"name": "Dumbbells Set",       "category": "Sports",      "base_price": 49.99},
    {"name": "Olive Oil 2L",        "category": "Grocery",     "base_price": 12.99},
]

STORES = ["STORE_001", "STORE_002", "STORE_003", "STORE_004", "STORE_005"]
STATUSES = ["placed", "processing", "shipped", "delivered"]
PAYMENT_METHODS = ["credit_card", "debit_card", "cash", "digital_wallet"]


def generate_order(order_num: int) -> dict:
    product = random.choice(PRODUCTS)
    quantity = random.randint(1, 5)
    price_variation = random.uniform(0.9, 1.1)
    unit_price = round(product["base_price"] * price_variation, 2)
    total_amount = round(unit_price * quantity, 2)
    return {
        "order_id":       f"ORD_{order_num:08d}",
        "store_id":       random.choice(STORES),
        "product_name":   product["name"],
        "category":       product["category"],
        "quantity":       quantity,
        "unit_price":     unit_price,
        "total_amount":   total_amount,
        "status":         random.choice(STATUSES),
        "payment_method": random.choice(PAYMENT_METHODS),
        "customer_id":    f"CUST_{random.randint(10000, 99999)}",
        "timestamp":      datetime.now().isoformat(),
    }


def main():
    print(f"🚀 Starting RetailFlow Event Producer...")
    print(f"📡 Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda x: json.dumps(x).encode('utf-8'),
        key_serializer=lambda x: x.encode('utf-8') if x else None,
    )
    print(f"✅ Connected! Publishing to topic: '{TOPIC_NAME}'")
    print(f"📦 Sending 1 order every 0.5 seconds... Press Ctrl+C to stop.\n")
    order_count = 1
    try:
        while True:
            order = generate_order(order_count)
            producer.send(topic=TOPIC_NAME, key=order["store_id"], value=order)
            print(f"[{order_count:05d}] ✉️  Published → "
                  f"Order: {order['order_id']} | "
                  f"Store: {order['store_id']} | "
                  f"Product: {order['product_name'][:20]:<20} | "
                  f"Amount: ${order['total_amount']:.2f} | "
                  f"Status: {order['status']}")
            order_count += 1
            time.sleep(0.5)
    except KeyboardInterrupt:
        print(f"\n⏹️  Stopped. Total orders published: {order_count - 1}")
        producer.flush()
        producer.close()

if __name__ == "__main__":
    main()