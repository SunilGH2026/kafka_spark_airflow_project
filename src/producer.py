import json
import os
import sys
import time
from datetime import datetime, timezone
from confluent_kafka import Producer, KafkaException

run_id = sys.argv[1]
producer = Producer({'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP', 'kafka:9092')})
errors = []

def delivered(err, msg):
    if err:
        errors.append(str(err))

for index in range(1, 11):
    order = {
        'run_id': run_id,
        'order_id': index,
        'customer_id': 500 + index,
        'product': ['Laptop', 'Mouse', 'Keyboard'][index % 3],
        'quantity': index % 4 + 1,
        'price': float([45000, 500, 1500][index % 3]),
        'order_timestamp': datetime.now(timezone.utc).isoformat(),
    }
    producer.produce('orders_raw', key=f'{run_id}:{index}', value=json.dumps(order), on_delivery=delivered)
    producer.poll(0)
remaining = producer.flush(30)
if remaining or errors:
    raise RuntimeError(f'Kafka delivery failed: remaining={remaining}, errors={errors}')
print(f'Published 10 orders for run {run_id}')
