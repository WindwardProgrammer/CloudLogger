Notifier

Handles Notification based events (Email, Texts, etc.) 

Planned paths:

sms: Text alerts via Twilio.
Email: Serving via in-house email address.
Webhooks: Teams/Discord push.

Decisions made: 

   - Postgres for workers over a Redis cache:
        - Redis is at worst the same speed as postgres for our task (See ["This Link"](https://www.youtube.com/watch?v=NAohUKXqvB0) for more detail)
        - However, re-using postgres means i can keep this simpler as a PoC. We're also in the best-case scenario for Postgres to be as fast as redis (Long workers)
      - 
- Running notification workers in the same container as the inbox-> delivery code:
  - This saves one more container to write. We can break it out eventually for scale. 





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