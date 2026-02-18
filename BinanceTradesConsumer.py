from confluent_kafka import Consumer
import pyodbc

conf = {
    "bootstrap.servers": "192.168.149.153:9092",
    "group.id": "my_group_1",
    "auto.offset.reset": "beginning",
}

SERVER = 'DESKTOP-DVUVJ0H'
DATABASE = 'BINANCE'
USERNAME = 'sa'
PASSWORD = 'sa'
DRIVER = '{ODBC Driver 17 for SQL Server}' 


connection_string = f'DRIVER={DRIVER};SERVER={SERVER};DATABASE={DATABASE};UID={USERNAME};PWD={PASSWORD};'

conn = pyodbc.connect(connection_string)

cursor = conn.cursor()


def consume_messages(consumer):
    try:
        msg = consumer.poll()
        if msg.error():
            print(f"Error: {msg.error()}")
        else:
            return msg.value().decode("UTF-8")
    except Exception as e:
        print(f"Unexpected error: {e}")



topic = "binance_data"

consumer = Consumer(conf)

consumer.subscribe([topic])

while True:
     cursor.execute(f"INSERT INTO [dbo].[ETH_RAW_DATA] (RAW_DATA) SELECT '{consume_messages(consumer)}'")
     cursor.commit()
    