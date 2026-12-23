from datetime import UTC, datetime


from pydantic import ValidationError

from mqtt_connector.common import setup_db, get_settings, Settings
from mqtt_connector.db_connectors.base_db import BaseDB
from mqtt_connector.models import EventSchema, SystemDataSchema

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion

from queue import Queue
import json


def mqtt_on_connect(client: mqtt.Client, userdata, flags, reason_code, properties):

    if reason_code.is_failure:
        print(f"Failed to connect: {reason_code}. loop_forever() will retry connection")
    else:
        client.subscribe("/systems/#", qos=1, ) #hardcoded qos1 for at-least once delivery

def mqtt_on_message(client: mqtt.Client, userdata: Queue, msg: mqtt.MQTTMessage):
    print(msg.topic+" "+str(msg.payload))

    sections = msg.topic.split("/")
    system_id, topic = sections[1:3] #format: systems/<system_id>/<topic>, i.e systems/1/data
    try:
        payload_json = json.loads(msg.payload)
    except json.JSONDecodeError as e:
        print("Invalid payload for "+ msg.topic+" : " + str(msg.payload))
        client.ack(msg.mid, qos=1) #if it can't be parsed, it never can. Skip it. 
        return
    data = SystemDataSchema(data=payload_json)
    new_message = EventSchema(id=None, #id set by DB on insert
        event_type="systems.data",
                              key=system_id,
                              payload=data)

    userdata.put({"mid": msg.mid, "event": new_message}) 
   

settings: Settings  = get_settings()
db = setup_db(settings)


client: mqtt.Client = mqtt.Client()

client.on_connect = mqtt_on_connect
client.on_message = mqtt_on_message

messageBuffer: Queue = Queue(maxsize=settings.mqtt_max_buffer_size)

client.user_data_set(messageBuffer) #get the buffer from user_data so it'll access correctly when async'd later
client.connect(settings.mqtt_broker_addr, settings.mqtt_broker_port,
               keepalive=settings.mqtt_keepalive, )
