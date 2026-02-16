from confluent_kafka import Consumer
import pyodbc


conf = {
    "bootstrap.servers": "192.168.149.153:9092",
    "group.id": "my_group",
    "auto.offset.reset": "beginning"
}

SERVER = 'DESKTOP-DVUVJ0H'
DATABASE = '<database-name>'
USERNAME = 'sa'
PASSWORD = 'sa'
DRIVER = '{ODBC Driver 18 for SQL Server}'


connection_string = f'DRIVER={DRIVER};SERVER={SERVER};DATABASE={DATABASE};UID={USERNAME};PWD={PASSWORD}'

conn = pyodbc.connect(connection_string)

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
    