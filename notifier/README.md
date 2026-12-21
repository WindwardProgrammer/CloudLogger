Notifier

Handles Notification based events (Email, Texts, etc.) 

Planned paths:

sms: Text alerts via Twilio.
Email: Serving via in-house email address.


listened-to channels:
    users/
            /userChanged
            -> userSchema (update data)
            /emailChanged
            -> new Email (user allowed one total)
            / phoneChanged 
            -> new Phone # (user allowed one total currently)
    alerts/
            /email
            -> list of emailSchema ( [userIDs], body)
            /text
                -> list of texts ( [userIDs], text < 255 char)


pushed-to channels:
    DeadLetters/
            notifications/ 
            -> [Event ID, failure info]