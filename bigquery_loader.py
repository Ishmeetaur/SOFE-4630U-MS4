import os
import json
from google.cloud import pubsub_v1, bigquery

# Setup
project_id = os.getenv("PROJECT_ID")
topic_name = os.getenv("TOPIC_NAME", "smart-meter")
subscription_name = os.getenv("BQ_SUB", "bq-sub")
dataset_id = os.getenv("BQ_DATASET", "smart_meter")
table_id = os.getenv("BQ_TABLE", "readings")

publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()
topic_path = publisher.topic_path(project_id, topic_name)
subscription_path = subscriber.subscription_path(project_id, subscription_name)

client = bigquery.Client()

# Ensure dataset and table exist
dataset_ref = client.dataset(dataset_id)
table_ref = dataset_ref.table(table_id)

try:
    client.get_dataset(dataset_ref)
except:
    client.create_dataset(dataset_id)
try:
    client.get_table(table_ref)
except:
    schema = [
        bigquery.SchemaField("pressure", "FLOAT"),
        bigquery.SchemaField("temperature", "FLOAT"),
        bigquery.SchemaField("humidity", "FLOAT")
    ]
    table = bigquery.Table(table_ref, schema=schema)
    client.create_table(table)

# Callback for incoming messages
def callback(message):
    data = json.loads(message.data.decode("utf-8"))
    rows_to_insert = [data]
    client.insert_rows_json(table_ref, rows_to_insert)
    message.ack()

# Subscribe to Pub/Sub
try:
    subscriber.create_subscription(
        name=subscription_path, topic=topic_path, filter='attributes:function="store"'
    )
except:
    pass

streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)
print("BigQuery Loader service running...")
try:
    streaming_pull_future.result()
except KeyboardInterrupt:
    streaming_pull_future.cancel()