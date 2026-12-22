Notifier

Handles Notification based events (Email, Texts, etc.) 

Planned paths:

sms: Text alerts via Twilio.
Email: Serving via in-house email address.


listened-to channels:
    ```
      alerts.
            .email
            -> { id: list[user_ids_to_transmit to],
                message: "Your Message Here
            }
            .text
                -> {
                        id: list[user_ids],
                        message: "your sms here"}
            .webhook {
                id: list[user_ids],
                message: "your webhook message here"
                }```


pushed-to channels:
    DeadLetters/
            notifications/ 
            -> [Event ID, failure info]