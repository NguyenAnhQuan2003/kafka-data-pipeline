# kafka_pipeline/src/consumer.py
import hashlib
import json
import logging
import os
import time
import sys
from pathlib import Path
from datetime import datetime
from kafka import KafkaConsumer
from confluent_kafka import Consumer, Producer, KafkaError  # <-- THÊM KafkaError
from pymongo import UpdateOne

from kafka_pipeline.logs.config_logs import setup_logging
from dotenv import load_dotenv
from kafka_pipeline.config.address import OUTPUT_DIR_FILE, INPUT_FILE_DB
from kafka_pipeline.config.mongodb_connect import get_mongo_client, MongoConfig, get_collection_name
from kafka_pipeline.config.address import MONGO_URI, MONGO_DB, MONGO_COLLECTION_T

load_dotenv()
setup_logging()

SOURCE_BOOTSTRAP = os.getenv("SOURCE_BOOTSTRAP")
SOURCE_USERNAME = os.getenv("SOURCE_USERNAME")
SOURCE_PASSWORD = os.getenv("SOURCE_PASSWORD")
SOURCE_TOPIC = os.getenv("SOURCE_TOPIC")

LOCAL_BOOTSTRAP = os.getenv("LOCAL_BOOTSTRAP")
LOCAL_USERNAME = os.getenv("LOCAL_USERNAME")
LOCAL_PASSWORD = os.getenv("LOCAL_PASSWORD")
LOCAL_TOPICS = os.getenv("LOCAL_TOPICS", "part-1,part-2,part-3,part-4").split(',')
BATCH_SIZE = int(os.getenv("BATCH_SIZE", 1000))
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", 20000))

os.makedirs(OUTPUT_DIR_FILE, exist_ok=True)
INPUT_FILE = os.path.join(OUTPUT_DIR_FILE, "product_views_1.jsonl")  # <-- SỬA: DÙNG FILE ĐẦU TIÊN

consumer_conf = {
    'bootstrap.servers': SOURCE_BOOTSTRAP,
    'security.protocol': 'SASL_PLAINTEXT',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': SOURCE_USERNAME,
    'sasl.password': SOURCE_PASSWORD,
    'group.id': f'full-sync-{int(time.time())}',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
}

producer_conf = {
    'bootstrap.servers': LOCAL_BOOTSTRAP,
    'security.protocol': 'SASL_PLAINTEXT',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': LOCAL_USERNAME,
    'sasl.password': LOCAL_PASSWORD,
    'acks': 0,
    'compression.type': 'gzip',
}

def get_target_topic(record):
    key = str(record.get('id', record.get('user_id', 'unknown')))
    idx = int(hashlib.md5(key.encode()).hexdigest(), 16) % len(LOCAL_TOPICS)
    return LOCAL_TOPICS[idx]

def consumer_server(idle_timeout=30):
    logging.info("BẮT ĐẦU LẤY TOÀN BỘ DỮ LIỆU TỪ KAFKA SẾP")

    start_time = time.time()
    consumer = Consumer(consumer_conf)
    consumer.subscribe([SOURCE_TOPIC])
    producer = Producer(producer_conf)

    count = 0
    last_message_time = time.time()

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                if time.time() - last_message_time > idle_timeout:
                    logging.info(f"KHÔNG CÓ DỮ LIỆU MỚI TRONG {idle_timeout}s → HẾT DỮ LIỆU!")
                    break
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logging.info(f"Đọc hết partition {msg.partition()}")
                else:
                    logging.error(f"Lỗi consumer: {msg.error()}")
                continue

            data = json.loads(msg.value().decode('utf-8'))
            data['test_transferred_at'] = datetime.now().isoformat()
            data['test_source_offset'] = msg.offset()

            target_topic = get_target_topic(data)
            producer.produce(target_topic, json.dumps(data).encode('utf-8'))

            count += 1
            last_message_time = time.time()

            if count % 100_000 == 0:
                elapsed = time.time() - start_time
                speed = count / elapsed if elapsed > 0 else 0
                logging.info(f"Đã chuyển {count:,} (~{speed:,.0f} msg/s)")

        producer.flush()
        total_elapsed = time.time() - start_time
        total_speed = count / total_elapsed if total_elapsed > 0 else 0
        logging.info(f"HOÀN TẤT! ĐÃ LẤY HẾT {count:,} BẢN GHI (~{total_speed:,.0f} msg/s)")

    finally:
        consumer.close()
        producer.close()

def consumer_local():
    logging.info(f"Xuất dữ liệu từ {len(LOCAL_TOPICS)} topic local...")

    consumer = KafkaConsumer(
        *LOCAL_TOPICS,
        bootstrap_servers=LOCAL_BOOTSTRAP.split(','),
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username=LOCAL_USERNAME,
        sasl_plain_password=LOCAL_PASSWORD,
        auto_offset_reset='earliest',
        group_id=f'export-group-{int(time.time())}',
        enable_auto_commit=False,
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        consumer_timeout_ms=300000
    )

    total = 0
    file_index = 1
    file_record_count = 0
    batch = []
    output_file = os.path.join(OUTPUT_DIR_FILE, f"product_views_{file_index}.jsonl")
    f = open(output_file, 'w', encoding='utf-8')

    try:
        for message in consumer:
            data = message.value.copy()
            data.pop('test_transferred_at', None)
            data.pop('test_source_offset', None)
            batch.append(data)

            if len(batch) >= BATCH_SIZE:
                for item in batch:
                    f.write(json.dumps(item, ensure_ascii=False) + '\n')
                total += len(batch)
                file_record_count += len(batch)
                batch.clear()

                if file_record_count >= CHUNK_SIZE:
                    f.close()
                    logging.info(f"Hoàn tất {output_file} ({file_record_count} bản ghi)")
                    file_index += 1
                    file_record_count = 0
                    output_file = os.path.join(OUTPUT_DIR_FILE, f"product_views_{file_index}.jsonl")
                    f = open(output_file, 'w', encoding='utf-8')
                    logging.info(f"Bắt đầu ghi: {output_file}")

                logging.info(f"Tổng đã xuất: {total}")

        if batch:
            for item in batch:
                f.write(json.dumps(item, ensure_ascii=False) + '\n')
            total += len(batch)

        f.close()
        logging.info(f"HOÀN TẤT XUẤT! {total} bản ghi → {OUTPUT_DIR_FILE}")

    finally:
        consumer.close()
        if not f.closed:
            f.close()

    return total

# === import_mongodb: IMPORT FILE ĐẦU TIÊN VÀO MONGODB ===
def import_mongodb():
    input_file = os.path.join(OUTPUT_DIR_FILE, "product_views_1.jsonl")
    file_path = Path(input_file)
    if not file_path.exists():
        logging.error(f"Không tìm thấy file: {file_path}")
        return

    logging.info(f"Import từ: {file_path}")
    cfg = MongoConfig(uri=MONGO_URI, db_name=MONGO_DB)
    client = get_mongo_client(cfg)
    collection = get_collection_name(client, cfg.db_name, MONGO_COLLECTION_T)

    total = 0
    batch = []

    try:
        with open(input_file, 'r', encoding='utf-8') as f:
            for line_num, line in enumerate(f, 1):
                line = line.strip()
                if not line: continue
                try:
                    doc = json.loads(line)
                    doc_id = doc.get("id")
                    if not doc_id: continue
                    doc["_id"] = doc_id
                    batch.append(doc)
                except json.JSONDecodeError:
                    continue

                if len(batch) >= 1000:
                    ops = [UpdateOne({"_id": d["_id"]}, {"$set": d}, upsert=True) for d in batch]
                    result = collection.bulk_write(ops, ordered=False)
                    total += result.upserted_count + result.modified_count
                    logging.info(f"Đã import {total} bản ghi...")
                    batch.clear()

        if batch:
            ops = [UpdateOne({"_id": d["_id"]}, {"$set": d}, upsert=True) for d in batch]
            result = collection.bulk_write(ops, ordered=False)
            total += result.upserted_count + result.modified_count

        logging.info(f"HOÀN TẤT IMPORT! {total} bản ghi → {MONGO_DB}.{MONGO_COLLECTION_T}")

    finally:
        client.close()