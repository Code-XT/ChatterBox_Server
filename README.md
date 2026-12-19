# ChatterBox Server

Real-time chat backend built with Socket.IO, Redis pub/sub and Kafka. Several server instances can run side by side: Redis fans each message out to every instance, and Kafka moves database writes off the real-time path.

## How it works

```
client ──socket.io──▶ server instance ──PUBLISH──▶ Redis channel "MESSAGE"
                                                          │
             every instance SUBSCRIBEs ◀──────────────────┘
                     │
                     ├─▶ emits the message to its own connected clients
                     └─▶ produces it to Kafka topic "MESSAGE"
                                   │
              consumer group ◀─────┘ ──▶ PostgreSQL (Prisma, table "messages")
```

1. A client sends a `message` event. The instance it is connected to publishes it to the Redis channel `MESSAGE`, together with the sender's socket id.
2. Every instance is subscribed to that channel and broadcasts the message to the clients connected to it, so users on different instances see the same conversation.
3. Each received message is also produced to the Kafka topic `MESSAGE`. A consumer (group `my-group`) writes messages to PostgreSQL through Prisma, so the database is never written to inside the socket handler.
4. The server keeps a list of online users: clients announce themselves with a `users` event, and every change is broadcast as `usersArray`.

## Socket.IO events

| Direction | Event | Payload |
|---|---|---|
| client → server | `message` | message text |
| client → server | `users` | user identifier to add to the online list |
| server → client | `message` | `{ msg, user }` |
| server → client | `usersArray` | array of online users |

## Stack

TypeScript, Node.js, Express, Socket.IO, Redis (ioredis), Kafka (kafkajs, SASL over TLS), PostgreSQL with Prisma.

## Running locally

```bash
npm install
cp .env.example .env        # then fill in the values below
npx prisma migrate deploy   # creates the messages table
npm start                   # nodemon + ts-node
```

Settings come from environment variables, or from a `.env` file (loaded with Node's built-in `process.loadEnvFile`, Node 20.12+). The server stops with a clear error if a required one is missing.

| Variable | Required | Purpose |
|---|---|---|
| `DATABASE_URL` | yes | PostgreSQL connection string (Prisma) |
| `KAFKA_BROKERS` | yes | comma-separated `host:port` list |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | yes | SASL/PLAIN credentials |
| `KAFKA_CA_PATH` | no | CA certificate for the broker's TLS (default `./ca.pem`) |
| `REDIS_HOST` | yes | Redis host |
| `REDIS_PORT` | no | default `6379` |
| `REDIS_USERNAME`, `REDIS_PASSWORD` | no | Redis credentials |
| `PORT` | no | HTTP/Socket.IO port (default `6969`) |

The web client lives in a separate repository.
