pip install kafka-python pandas
from kafka import KafkaConsumer
import json
import pandas as pd

# Connect to Kafka topic 'insights_topic'
consumer = KafkaConsumer(
    'insights_topic',
    bootstrap_servers=['localhost:9092'],  # Change if needed
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='insights-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# Keep incoming data for insights calculation
records = []

print("Listening to insights stream...")

for msg in consumer:
    record = msg.value
    print(f"Received: {record}")
    
    # Store record
    records.append(record)
    
    # Create DataFrame for calculations
    df = pd.DataFrame(records)
    
    # Example insight: Average of numeric field 'metric'
    if 'metric' in df.columns:
        avg_metric = df['metric'].mean()
        total_records = len(df)
        print(f"Insight -> Average metric: {avg_metric:.2f}, Total records: {total_records}")
