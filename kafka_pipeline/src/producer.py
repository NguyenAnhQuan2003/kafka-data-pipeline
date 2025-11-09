import json
import logging
import os
from kafka_pipeline.logs.config_logs import setup_logging
from dotenv import load_dotenv
from kafka_pipeline.config.address import OUTPUT_DIR_FILE
from kafka import KafkaConsumer
import time
load_dotenv()
setup_logging()

LOCAL_BOOTSTRAP = os.getenv("LOCAL_BOOTSTRAP")
LOCAL_USERNAME = os.getenv("LOCAL_USERNAME")
LOCAL_PASSWORD = os.getenv("LOCAL_PASSWORD")
LOCAL_TOPICS = os.getenv("LOCAL_TOPICS").split(',')
BATCH_SIZE = int(os.getenv("BATCH_SIZE", 1000))
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", 20000))

os.makedirs(OUTPUT_DIR_FILE, exist_ok=True)



