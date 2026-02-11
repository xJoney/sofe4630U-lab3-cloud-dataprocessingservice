from google.cloud import pubsub_v1      # pip install google-cloud-pubsub  ##to install
import glob                             # for searching for json file 
import json
import os 

# Search the current directory for the JSON file (including the service account key) 
# to set the GOOGLE_APPLICATION_CREDENTIALS environment variable.
files=glob.glob("*.json")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"]=files[0];

# Set the project_id with your project ID
project_id="ivory-signer-484903-e8";
topic_name = "smartMeterProcessed";   # change it for your topic name if needed
subscription_id = "smartMeterProcessed-sub";   # change it for your topic name if needed

# create a subscriber to the subscriber for the project using the subscription_id
subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(project_id, subscription_id)
topic_path = 'projects/{}/topics/{}'.format(project_id,topic_name);

print(f"Listening for messages on {subscription_path}..\n")

# A callback function for handling received messages
def callback(message: pubsub_v1.subscriber.message.Message) -> None:

    # deserialize JSON
    decoded = message.data.decode('utf-8')
    record = json.loads(decoded)

    # iterate over dictionary, return key value pair
    for key, value in record.items():
        if key == 'temperature':
            print(f"{key}: {value:.2f} °F (converted from Celsius)")
        elif key == 'pressure':
            print(f"{key}: {value:.4f} psi (converted from kPa)")
        else:
            print(f"{key}: {value}")
    print("============================\n")
    
   # lets Pub/Sub know it processed and received the messages
    message.ack()
    
with subscriber:
    streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)
    try:
        streaming_pull_future.result()
    except KeyboardInterrupt:
        streaming_pull_future.cancel()
        
