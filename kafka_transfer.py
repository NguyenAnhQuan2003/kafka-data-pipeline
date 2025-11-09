# kafka_transfer_ultra.py
import hashlib, json, logging, os, time
from datetime import datetime
from confluent_kafka import Consumer, Producer, KafkaError
from kafka_pipeline.logs.config_logs import setup_logging
from dotenv import load_dotenv

load_dotenv()
setup_logging()

consumer_conf = {
    'bootstrap.servers': os.getenv("SOURCE_BOOTSTRAP"),
    'security.protocol': 'SASL_PLAINTEXT',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': os.getenv("SOURCE_USERNAME"),
    'sasl.password': os.getenv("SOURCE_PASSWORD"),
    'group.id': f'ultra-sync-{int(time.time())}',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
}

producer_conf = {
    'bootstrap.servers': os.getenv("LOCAL_BOOTSTRAP"),
    'security.protocol': 'SASL_PLAINTEXT',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': os.getenv("LOCAL_USERNAME"),
    'sasl.password': os.getenv("LOCAL_PASSWORD"),
    'acks': 0,
    'compression.type': 'gzip',
    'batch.size': 32768,
    'linger.ms': 5,
    'queue.buffering.max.messages': 1000000,   # TĂNG LÊN 1 TRIỆU
    'queue.buffering.max.ms': 5,
}

def get_target_topic(data):
    key = str(data.get('id', data.get('user_id', 'unknown')))
    idx = int(hashlib.md5(key.encode()).hexdigest(), 16) % 4
    return os.getenv("LOCAL_TOPICS", "part-1,part-2,part-3,part-4").split(',')[idx]

def transfer_ultra():
    logging.info("BẮT ĐẦU ĐỒNG BỘ TOÀN BỘ DỮ LIỆU – KHÔNG BAO GIỜ ĐẦY QUEUE!")

    consumer = Consumer(consumer_conf)
    producer = Producer(producer_conf)
    consumer.subscribe([os.getenv("SOURCE_TOPIC")])

    count = 0
    start = time.time()
    last_msg_time = time.time()

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                if time.time() - last_msg_time > 300:
                    logging.info("HẾT DỮ LIỆU SAU 300s IM LẶNG!")
                    break
                continue

            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logging.error(f"Lỗi: {msg.error()}")
                continue

            data = json.loads(msg.value().decode('utf-8'))
            data['test_transferred_at'] = datetime.now().isoformat()

            producer.produce(
                get_target_topic(data),
                json.dumps(data).encode('utf-8')
            )

            count += 1
            last_msg_time = time.time()

            # SIÊU QUAN TRỌNG: poll() để xả queue!
            if count % 10000 == 0:
                producer.poll(0)
                speed = count / (time.time() - start)
                logging.info(f"ĐÃ CHUYỂN {count:,} (~{speed:,.0f} msg/s)")

        producer.flush(timeout=120)
        total_time = time.time() - start
        logging.info(f"HOÀN TẤT! ĐÃ CHUYỂN {count:,} BẢN GHI TRONG {total_time:.1f}s (~{count/total_time:,.0f} msg/s)")

    finally:
        consumer.close()
        producer.flush()
        del producer

if __name__ == "__main__":
    transfer_ultra()