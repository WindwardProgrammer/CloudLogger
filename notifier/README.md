# Notifier Service

Handles Notification based events (Email, Texts, etc.) . Publish to `alerts.system` to alert everyone who works on a system; see [Kafka Topics](#kafka-topics). 

Stack: Postgres DB with a kafka consumer. A dispatcher loop parses new messages into their delivery channels, and a pool of sender threads (4 by default, `SENDER_WORKERS`) makes the alert calls in parallel.

Containers:
    - Consumer.py:  
    ``` kafka topics -> consumer -> InboxSchema in Postgres```
Loads messages from the broker, validates the ID and topic exists, loads into Inbox. 
    - Main:
       Has two loops.
        Dispatcher:
      ``` Inbox -> Validation -> DeliverySchema in Postgres ```
      Validates messages posted to inbox. Fans out the messages from 1 inbox message to multiple potential delivery. Each delivery row is one person, so triggers one write to the user. 
    - Worker threads:
        ``` DeliverySchema -> Sender -> 3rd party API's (Discord, Twilio, etc) ```
        - Long-lived worked that take the parsed messages and try to call the third party api's. Each unique delivery channel has a Sender type, which handles that provider's sending semantics (rate limiting per channel is not built yet). If the message succeeds, the row is marked `sent`; a temporary failure is marked `retry` with a growing wait, up to `SENDER_MAX_ATTEMPTS` (5); a permanent failure, or running out of attempts, marks it `failure`. 



# Running in Development
Copy the examples first: `.env.example` -> `.env` and `secrets_example/` -> `secrets/`.
```cp .env.example .env ; cp secrets_example/ secrets/ -recurse ```
Then, go through and update user/ and password to new values in secrets.
In the ENV file, you'll need to update the database URL. 
 The user and password in `DATABASE_URL` must match `secrets/postgres_user` and `secrets/postgres_password`.

Full system (with Kafka), from the repository root:
```docker compose up --build -d```

The root compose includes this directory's compose file plus `notifier.override.yaml`, which connects the consumer to `kafka-broker`. Running ```docker compose up --build -d``` inside `notifier/` starts the notifier alone (Postgres, migrate, consumer, dispatcher); the consumer then has no broker to reach and just logs poll errors.

Services:
- `notifier-postgres`: Database for messaging. 
- `notifier-migrate`: one-shot; runs `alembic upgrade head`, then exits. The consumer and dispatcher wait for it.
- `notifier-consumer`: Kafka consumer -> inbox table. Stores new events.
- `notifier-dispatcher`: `python -m notifier.main`; Inbox -> Delivery, plus the sender thread pool.

Logs: ```docker compose logs -f notifier-dispatcher```

# Running Tests
Tests use a throwaway SQLite file, so they need neither Docker nor Postgres. From `notifier/`:
```uv run pytest```

Or inside a running container, after composing up:
```docker exec -t notifier_dispatcher uv run pytest```

# Updating the Database Model
Alembic is used for migrations. After changing the tables in `src/notifier/db_connectors/sql_db.py`:

Compose the notifier in development, from `notifier/`:
```docker compose down -v```, ```docker compose up --build -d```
then, with the containers up:
``` docker compose run --rm --no-deps -v "${PWD}\alembic\versions:/code/alembic/versions" notifier-migrate alembic revision --autogenerate -m "describe change"```

Check the generated file in `alembic/versions/` before committing it. Autogenerate writes `Text()` inside the JSONB columns; change it to `sa.Text()`, or the migration fails with a NameError.

Afterwards, re-run compose up to build the new revision into the image. The `notifier-migrate` container loads the new revision and migrates the database before the consumer and dispatcher start.

`uv run alembic check` reports whether the models and the migrations still match.


# Implementation:
   Webhooks are done for PoC. Twilio and email both return failures for now. 
  Message processing and handling tested end to end. 

Decisions made: 

   - Postgres for workers over a Redis cache:
        - Redis is at worst the same speed as postgres for our task (See ["This Link"](https://www.youtube.com/watch?v=NAohUKXqvB0) for more detail)
        - However, re-using postgres means i can keep this simpler as a PoC. We're also in the best-case scenario for Postgres to be as fast as redis (Long workers)
      - 
- Running notification workers in the same container as the inbox-> delivery code:
  - This saves one more container to write. We can break it out eventually for scale. 


# Kafka Topics


listened-to channels:

Every message needs:
- **Key:** the event's id in the service that sends it (its outbox id), as a number.
- **`source` header:** that service's name, e.g. `db`. Letters, digits, `.`, `_` and `-`; up to 100. Don't change it later.
- **Value:** the JSON payload.

The source and id together identify an event, and repeats are dropped. Messages without the header are accepted as source `unknown`, but two services that both leave it out can lose alerts when their ids match.

## `alerts.system`: alert the people who work on a system
The sender says what happened. The notifier asks the user DB who works on the system with notifications enabled, sends to every address they registered, and formats the text for each channel.
```
{
    "system_id": "sys-1",
    "severity":  "critical",                  # info, warning or critical
    "title":     "Pump 2 over temperature",   # one line
    "short":     "Pump 2 at 95C",             # optional; SMS text
    "body":      "Longer text..."             # optional; email and webhook text
}
```

| Channel | Gets |
|---|---|
| Email | subject `[CRITICAL] title`; text `body`, else `short`, else `title` |
| SMS | `[CRITICAL] short`, else the title; cut to 160 characters |
| Webhook | `[CRITICAL] title`, then `body` (else `short`) on the next line |

To receive alerts, a user needs (in the user DB's API):
1. An address: `POST /users/{user_id}/alerts`
2. A link to the system: `PUT /systems/{system_id}/users/{user_id}`. Add `?notifications_enabled=false` to mute it.

- Recipients are remembered for a minute (`RECIPIENT_CACHE_TTL_S`), so changes can take that long to apply.
- If the user DB can't be reached, the alert stays pending and is retried.
- An invalid alert, or one for a system that isn't registered, is logged and dropped.

## Channel topics: alert specific addresses
Topic names come from `alertEnum` in `models.py`. The sender supplies the addresses and the finished text:
```
{
    "id":   list[str],   # recipients; always a list, even for one
    "body": str          # the alert text
}
```

| Topic | `id` entries | Sender |
|---|---|---|
| `alerts.email` | email addresses | Microsoft Graph (stub: retries, then fails) |
| `alerts.sms` | phone numbers | Twilio (stub: retries, then fails) |
| `alerts.webhook` | https webhook URLs; internal addresses are refused when sending | Webhook: Discord gets `{"content": body}` (cut to 2000 chars), Teams Workflows gets an Adaptive Card, anything else (Slack, ...) gets `{"text": body}` |

Example, `alerts.webhook`:
```
{"id": ["https://discord.com/api/webhooks/..."], "body": "System 42 is down"}
```

An alert without a non-empty `id` list of strings, or without a payload, is logged and dropped by the dispatcher. One without `body` text fails when sent.

`users.*` topics are also stored in the Inbox but not handled yet; they stay pending.


pushed-to channels (planned; nothing is published yet, invalid messages are only logged):
    DeadLetters/
            notifications/ 
            -> [Event ID, failure info]