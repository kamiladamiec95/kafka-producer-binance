from confluent_kafka import Consumer

conf = {
    "bootstrap.servers": "192.168.149.153:9092",
    "group.id": "my_group",
    "auto.offset.reset": "beginning"
}

topic = "binance_data2"

consumer = Consumer(conf)

consumer.subscribe([topic])

while True:
    msg = consumer.poll() 
    print(msg.value())