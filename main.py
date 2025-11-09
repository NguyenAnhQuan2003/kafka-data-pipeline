from kafka_pipeline.src.consumer import consumer_local, consumer_server, import_mongodb

if __name__ == "__main__":
    # print("BẮT ĐẦU ĐỒNG BỘ TOÀN BỘ")
    # consumer_server(idle_timeout=30)
    print("\nXuất file...")
    total = consumer_local()
    if total > 0:
        print("\nImport MongoDB...")
        import_mongodb()
        print("HOÀN TẤT!")
    else:
        print("Không có dữ liệu.")