import pandas as pd
import json
import time
from kafka import KafkaProducer

# ======================================
# Kafka Configuration
# ======================================

TOPIC_NAME = "big_data_project"
BOOTSTRAP_SERVER = "localhost:9092"

# ======================================
# Create Kafka Producer
# ======================================

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVER,
    value_serializer=lambda x: json.dumps(x).encode("utf-8")
)

# ======================================
# Read Streaming CSV
# ======================================

df = pd.read_csv(
    "file:///home/talentum/Big_data_project/Testing_data_final_1.csv"
)

total_records = len(df)

print("==========================================")
print(" Kafka Producer Started")
print("==========================================")
print("Topic          :", TOPIC_NAME)
print("Total Records  :", total_records)
print("Speed          : 1 record every 0.06 sec")
print("Expected Time  : ~10 Minutes")
print("==========================================")

# ======================================
# Stream Records
# ======================================

start_time = time.time()

for i, row in df.iterrows():

    message = row.to_dict()

    producer.send(TOPIC_NAME, value=message)

    producer.flush()

    print(f"[{i+1}/{total_records}] Sent Transaction : {message['trans_num']}")

    # Delay for real-time streaming (~10 min for 10k rows)
    time.sleep(0.006)

end_time = time.time()

print("\n==========================================")
print("Streaming Completed Successfully")
print("==========================================")
print(f"Total Records Sent : {total_records}")
print(f"Total Time Taken   : {round((end_time-start_time)/60,2)} Minutes")
print("==========================================")

producer.close()
