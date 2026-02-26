import os
import json
from google.cloud import pubsub_v1

# Setup
project_id = os.getenv("PROJECT_ID")
topic_name = os.getenv("TOPIC_NAME", "smart-meter")
subscription_name = os.getenv("CONVERT_SUB", "convert-sub")

publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()
topic_path = publisher.topic_path(project_id, topic_name)
subscription_path = subscriber.subscription_path(project_id, subscription_name)

# Conversion functions
def convert_pressure(kpa):
    return kpa / 6.895

def convert_temperature(c):
    return c * 1.8 + 32

# Callback for incoming messages
def callback(message):
    data = json.loads(message.data.decode("utf-8"))
    data["pressure"] = convert_pressure(data["pressure"])
    data["temperature"] = convert_temperature(data["temperature"])
    publisher.publish(topic_path, json.dumps(data).encode("utf-8"),
                      function="store")
    message.ack()

# Subscribe to Pub/Sub
try:
    subscriber.create_subscription(
        name=subscription_path, topic=topic_path, filter='attributes:function="convert"'
    )
except:
    pass

streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)
print("ConvertReading service running...")
try:
    streaming_pull_future.result()
except KeyboardInterrupt:
    streaming_pull_future.cancel()