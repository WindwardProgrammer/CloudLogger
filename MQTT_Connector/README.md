# MQTT Connector

Main ingestion module for the Cloud logger system.

legacy systems connect to an MQTT broker to post data. The original Connector:
- Read the MQTT server,
- Processed each message,
- Checked if it was valid,
- Checked if the system existed and valid to record in the database,
- Output a failure alert for bad systems,
- Checked each system message for a unique fault identifier,
- Checked if there were users who were subscribed to alerts,
- Ran the Email / webhook system 
- And stored the data in an InfluxDB table. 

Beyond maybe ordering a coffee, the only thing the connector *didn't* do was present the data. That was instead run through a Grafana instance tied into the InfluxDB table. 

The majority of functionality has been split out:
        - Data validation and storage goes to the InfluxDB module.
        - User and system information was moved into a user DB with a restAPI (the db/ folder)
        - Notifications and retry logic moved into Notifier/, with teams webhooks and twilio added

The only work this Connector now does is taking in the data and outputing it into Kafka so that other parts can consume it. 
In production, connections are secured by enforcing TLS connections on Mosquitto. For this demo, Connections are unauthenticated (and secured by not running externally). 


# Kafka Topics


Published channels:

Systems.Data:
```
Key: str, System ID
Value: JSON {dedup_id: uuid
data: dict{sensor_name: value} (NaN and infinity readings are sent as null)
received_ts: ISO 8601 UTC time the connector received the message}
```



```mermaid
graph LR
    A[Write] --> B[Preview]
    B --> C[Share]
```