from google.cloud import pubsub_v1      # pip install google-cloud-pubsub  ##to install
import glob                             # for searching for json file 
import json
import os 
import csv

# Search the current directory for the JSON file (including the service account key) 
# to set the GOOGLE_APPLICATION_CREDENTIALS environment variable.
files=glob.glob("*.json")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"]=files[0];

# Set the project_id with your project ID
project_id="ivory-signer-484903-e8";
topic_name = "smartMeter";   # change it for your topic name if needed

# create a publisher and get the topic path for the publisher
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_name)
print(f"Published messages with ordering keys to {topic_path}.")

with open('Labels.csv') as file:
    reader = csv.DictReader(file) # converts each row into dictionary
    ID = 0
    for row in reader:
        # Map CSV columns to database columns
        msg = {
            "ID": ID,  
            "time": int(float(row["time"])),
            "profile_name": row["profileName"],  # CSV has "profileName", DB expects "profile_name"
            "temperature": float(row["temperature"]) if row["temperature"] else None,
            "humidity": float(row["humidity"]) if row["humidity"] else None,
            "pressure": float(row["pressure"]) if row["pressure"] else None
        }
        
        ID += 1  # Increment for next message (id doesnt exist in csv but needed in table for mySQL)

        # serializing dictionairy
        message_json = json.dumps(msg) 
        message_bytes = message_json.encode('utf-8')

        print(f'Publishing: {message_json}')

        # publishing to topic
        result = publisher.publish(topic_path,data=message_bytes)
        result.result()

