import json
import uuid

from confluent_kafka import Producer


producer_config = {

'bootstrap.servers': 'localhost:9092' #bootstrap servers provide the initial hosts that act as the starting point for a kafka client to discover the full set of alive servers in the cluster

}

producer = Producer(producer_config)

def delivery_report(err, msg):
    if err:
        print(f'Message delivery failed: {err}')
    else:
        print(f"delivered{msg.value().decode('utf-8')}")
        print(f"delivered to {msg.topic()} : partition {msg.partition()} :at offset {msg.offset()} : {msg.value().decode('utf-8')}")


order = {

    "order_id" : str(uuid.uuid4()),
    "user": "dan",
    "item" : "coconut fish",
    "quantity" : 6

}

value = json.dumps(order).encode("utf-8") #encode to to turn into bytes which kafka understands


producer.produce(
    topic="orders",
    value=value,
    callback = delivery_report

)

producer.flush()




