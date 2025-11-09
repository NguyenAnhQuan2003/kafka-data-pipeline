from kafka_pipeline.tests.import_mongodb import import_mongodb
from kafka_pipeline.tests.test_transfer import transfer
from kafka_pipeline.tests.consumer_mongodb import export_from_kafka
if __name__ == "__main__":
    transfer()
    export_from_kafka()
    import_mongodb()