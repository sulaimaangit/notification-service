# Notification service

Takes events through an API and turns them into emails. Every accepted event is stored before the caller gets an answer, so nothing is lost when Kafka, the mail server or the service itself goes down.

```mermaid
flowchart LR
    client[Client] -->|POST /api/events| api

    subgraph service[Notification service]
        api[API]
        relay[Outbox relay]
        consumer[Consumer]
    end

    api -->|"notification + outbox row,<br>one transaction"| db[(PostgreSQL)]
    db -->|unsent rows| relay
    relay --> main[["notifications"]]
    main --> consumer
    consumer -->|failed| retry[["retry topics<br>2, 6, 18, 54, 60 s"]]
    retry --> consumer
    consumer -->|gave up| dlt[["dead-letter topic"]]
    consumer -->|lock, check, mark as sent| db
    consumer -->|SMTP| mail[Mailpit]
    dlt -->|mark as failed| db
    db -.->|replay through the outbox| relay
```

## Run it

You need Docker with about 1 GB of free memory. Copy `.env.example` to `.env` and change the password, then:

```
docker compose up -d --build --wait
```

| What | Where |
|---|---|
| API | http://localhost:8091 |
| Inbox with every email | http://localhost:8026 |

Create a user and send an event. In PowerShell 5.1, use Git Bash for these.

```
curl -X PUT http://localhost:8091/api/users/asha -H "Content-Type: application/json" \
  -d '{"email": "asha@example.com", "mutedTypes": []}'

curl -X POST http://localhost:8091/api/events -H "Content-Type: application/json" \
  -d '{"eventId": "order-17-shipped", "userId": "asha", "type": "order-shipped",
       "data": {"orderId": "17", "name": "Asha", "carrier": "DTDC"}}'
```

Send the same event again: the answer says `"repeated": true` and there is no second email.

## API

| Request | What it does |
|---|---|
| `PUT /api/users/{id}` | Sets the address and the muted types |
| `POST /api/events` | Accepts an event. The sender picks the `eventId` |
| `GET /api/notifications/{id}` | Status, number of attempts and last error |
| `GET /api/notifications?eventId=` | The same, by the sender's own id |
| `GET /api/notifications?status=FAILED` | The oldest 100 with that status |
| `POST /api/notifications/{id}/replay` | Sends a failed one again |
| `POST /api/notifications/replay` | Sends all failed ones again |

A notification is `PENDING`, then `SENT`, `SKIPPED` (muted by the user) or `FAILED`. Templates are the files in `src/main/resources/notifications`: the first line is the subject, the rest is the body. Adding a type is adding a file.

## When things go wrong

| What fails | What happens |
|---|---|
| Kafka | Events are still accepted. They wait in the outbox table and go out when Kafka is back. |
| Mail server, up to about 2 minutes | Each email is tried again after 2, 6, 18, 54 and 60 seconds. Other messages are not held up. |
| Mail server, for longer | The notification goes to the dead-letter topic and becomes `FAILED`. Replay it when the server is back. |
| Address refused (SMTP 5xx) | `FAILED` right away, because trying again cannot help. |
| The service | Kafka delivers unconfirmed messages again. The ones already sent are recognised by their status. |
| PostgreSQL | Events are refused with an error, so the sender knows to try again. |

## When a duplicate can still happen

Sending an email and saving "sent" are two systems, and nothing can commit both at once. One of the two has to come first:

- **Save first:** a crash in between loses the email.
- **Send first:** a crash in between sends it twice. This service does this, because a second email is better than none.

So a second email is possible when:

1. **The service dies in the moment** between the mail server's OK and the database commit.
2. **The mail server's OK gets lost**, for example in a timeout after it took the message. The service cannot tell this from a failure and tries again.
3. **The database commit fails** right after the email was sent.
4. **The sender uses a new `eventId`** for the same event. They look like two events.

In the first three cases both emails have the same `Message-ID`, which some mail systems use to hide the copy.

## Design decisions

- **Outbox instead of writing to Kafka from the API.** The database and Kafka cannot share a transaction. Writing to both could save a notification that is never sent. The outbox row is saved with the notification, and a relay moves it to Kafka afterwards.
- **Kafka carries only the notification id.** The data stays in one place, and an old message cannot bring back old content.
- **The row is locked while the email is sent.** Two copies of a message cannot both find it unsent: the second waits, then sees `SENT`. The cost is one database connection per email being sent, at most 3 per topic. SMTP timeouts limit how long.
- **Retry topics instead of waiting in the consumer.** A failed message waits in another topic, so the ones behind it continue. The price is that a retried email can arrive after a newer one.
- **Replay goes through the outbox.** It gets the same guarantees and a full set of attempts, and works the same with several instances. Reading back the dead-letter topic by offset would need its own bookkeeping.
- **Refuse early.** Unknown types, unknown users and missing template values get a 4xx. After a 202, only delivery can fail.
- **Preferences are checked when sending,** so muting also works for emails that are still waiting.

## Tests

```
./mvnw test                      # needs Docker
python tests/crash.py app        # needs the stack; also: mail, kafka
```

`./mvnw test` starts a real Kafka, PostgreSQL and mail server. It covers 50 copies of an event at once, 30 copies of a Kafka message at once, a frozen mail server, a refused address, dead letters with replay, a consumer restart and a frozen Kafka.

`crash.py` sends 1,000 events and uses `kill -9` while they are being handled. It fails if nothing was waiting at that moment, because then the kill proved nothing. My first version had exactly that flaw: it passed, but the log showed that no delivery had been interrupted.

## Measured

On a Windows 11 PC with Docker limited to 10 GB and 14 CPUs. Each run sends 1,000 events for 50 users, and the sender repeats a request until it gets an answer.

| Killed with `kill -9` | Waiting when it struck | Notifications sent | Emails | Duplicates | Needed a retry |
|---|---|---|---|---|---|
| The service, twice | 487 | 1,000 of 1,000 | 1,003 | 3 | 0 |
| The mail server, back after 20 s | 39 | 1,000 of 1,000 | 1,000 | 0 | 30, with up to 4 attempts |
| Kafka, back after 5 s | 36 | 1,000 of 1,000 | 1,000 | 0 | 0 |

**What this says:** nothing was lost in any run. The 3 duplicates are the first case from the section above: the service died after the mail server's OK and before the commit. The sender also had to repeat 240 requests while the service was down, and none of those caused a second email.

The four containers together used about 770 MB right after the runs.

## Limits

- One Kafka broker and one database, each with one copy of the data. Losing a disk loses events. Real use needs three brokers and a database replica.
- A user can have one address and only email. The API has no login, so its port is open to this computer only.
- Old notifications are never deleted.
- The relay asks the database for work 5 times a second, which adds up to 0.2 s to each email.
- Links to unsubscribe, bounces reported later by email, and sending limits per user are missing.
