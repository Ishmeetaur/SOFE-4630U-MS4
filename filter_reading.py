import os
import json
from google.cloud import pubsub_v1

# Setup
project_id = os.getenv("PROJECT_ID")
topic_name = os.getenv("TOPIC_NAME", "smart-meter")
subscription_name = os.getenv("FILTER_SUB", "filter-sub")

publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()
topic_path = publisher.topic_path(project_id, topic_name)
subscription_path = subscriber.subscription_path(project_id, subscription_name)

# Callback for incoming messages
def callback(message):
    data = json.loads(message.data.decode("utf-8"))
    # Filter out readings with None
    if None not in data.values():
        publisher.publish(topic_path, json.dumps(data).encode("utf-8"),
                          function="convert")
    message.ack()

# Subscribe to Pub/Sub
try:
    subscriber.create_subscription(
        name=subscription_path, topic=topic_path
    )
except:
    pass

streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)
print("FilterReading service running...")
try:
    streaming_pull_future.result()
except KeyboardInterrupt:
    streaming_pull_future.cancel()