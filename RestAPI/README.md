## Overview
 

This is a modern rewrite of an internal data pipeline. 

The system has been written as business needs changed from early 2020 to 2026. Origianlly, the system was designed for a one-off project- We had a reformer that was being deployed on a truck bed in rural china, and we needed a way to stream the data back to the US. 

From there, it was expanded upon for larger systems. We originally bundled an executable that allowed Engineers to log data from a PLC's CANBus network. 

Then, we started leaving systems operating overnight. Most failures for our reformers are safe failures- they result in the system turning off and slowly cooling. However, it takes hours to heat a system; a failure around 8-10pm at night would require 6-8 hours of heating the following day, costing a full day of delay.

Our original methods worked, but were clunky. Having an engineer drive in at 8pm is fine once or twice, but gets untenable more than that. Further, with travel time and Oregon's Winters making night driving slow, it wasn't scalable. Remotely connecting to the systems worked, but engineers would routinely wake up at 2-3am to check the system, tiring them out the next day. 

From the CAN logger, we already had access to data logging; including a fault value. It became a small feature to have the logger trigger an email alert to the team, as well as a teams notification on failure.  Now we had an on call system that didn't leave our engineers tired. 

But the Logger could only be used internally. The logger application was stand alone, and required a windows PC to run it. We could use it with our own customers, but we couldn't reuse the email alerts since the credentials had to live on their hardware. Besides, each Hydrogen Reformer was supposed to be standalone- having the logger required a computer or laptop being sent with each build. COmbine this with each customer having their own IT requirements, and the design didn't scale past 10 systems. 

So, what do you do with it? Take the credentials out of the application. Move from a PC based system to an edge computer installed in each cabinet. The data logging was kept both on the reformer and now in our backend server- allowing us to visualize reformer failures for our customers before we even got the call for help.

 The stack works well. Each remote system connects to a Mosquitto MQTT server.  A python backend listener reads each MQTT message, parse the data through a schema, and loads into an InfluxDB server. Configuration for each system and notifcation info is sourced from a separate SQLite database.  We then run a Grafana instance to visualize and display the data.


 However, there's some key issues with the logic, accumulated by layers of outdated assumptions:

 - Each reformer needs it's own schema. Schemas are shipped with the python listener.  
    - Loading a new schema requires reloading the entire service. 
- The service is itself is brittle. A hard crash on the listener knocks out everything- Data is lost, notifications go down, and there's no automatic recovery.


- The Grafana server is hosted locally. It's safer (Especially given Black October just a while ago), but it makes it hard access while travelling. 


With these knocked out, let's break the system up.

- THe data listener should be abstracted out from the schema / user information. SInce the notifications are going to be small, we'll keep the notifications with the user API. 
- Since we're going to be building microservices, we'll build on top of Kafka for passing messages. We could re-use the MQTT broker used for our producers, but this isolates our exposed service from the rest of the logic. 


- The data listener will only validate the MQTT messages and output it onto Kafka. This lets us run several in parallel.


