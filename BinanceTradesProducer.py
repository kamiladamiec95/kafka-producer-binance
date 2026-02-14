import websocket
from confluent_kafka import Producer


conf = {
    "bootstrap.servers": "192.168.149.153:9092"
}

topic = "binance_data2"

producer = Producer(conf)

def on_message(ws, message):
    producer.produce(topic=topic, key="eth", value=message)
    producer.flush()

ws = websocket.WebSocketApp(
    "wss://stream.binance.com:9443/ws/ethusdt@trade",
    on_message=on_message
)


ws.run_forever()