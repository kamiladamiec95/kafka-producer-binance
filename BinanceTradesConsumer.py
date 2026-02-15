from confluent_kafka import Consumer

conf = {
    "bootstrap.servers": "192.168.149.153:9092",
    "group.id": "my_group",
    "auto.offset.reset": "beginning"
}

def consume_messages(consumer):
    try:
        msg = consumer.poll()
        if msg.error():
            print(f"Error: {msg.error()}")
        else:
            return msg.value().decode("UTF-8")
    except Exception as e:
        print(f"Unexpected error: {e}")



topic = "binance_data2"

consumer = Consumer(conf)

consumer.subscribe([topic])

while True:
    print(consume_messages(consumer))
    