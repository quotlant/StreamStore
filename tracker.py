import json

from confluent_kafka import Consumer

consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'order-tracker-v2', #group id identifies the consumer group the consumer belongs to
    'auto.offset.reset': 'earliest' #tells kafka consumer what to do when it doesnt remember orr find the last message read so start with the earliest

}

consumer = Consumer(consumer_config)

consumer.subscribe(["orders"])

print("🟢 consumer is running snd subscribed to orders topic ")
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("❌ Error:", msg.error())
            continue


        value = msg.value().decode('utf-8')
        order = json.loads(value)
        print(f"📦 Received order: {order['quantity']} x {order['item']} from {order['user']}")

except KeyboardInterrupt:
    print("\n🔴 stopping consumer")

finally:
    consumer.close()
