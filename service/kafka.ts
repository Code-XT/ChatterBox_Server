import { Kafka, Producer } from "kafkajs";
import fs from "fs";
import path from "path";
import { prismaClient } from "./prisma";
import { config } from "./config";
const { Partitioners } = require("kafkajs");

const kafka = new Kafka({
  brokers: config.kafka.brokers,
  ssl: {
    ca: [fs.readFileSync(path.resolve(config.kafka.caPath), "utf-8")],
  },
  sasl: {
    mechanism: "plain",
    username: config.kafka.username,
    password: config.kafka.password,
  },
});

let producer: Producer | null = null;

export async function createProducer() {
  if (producer) return producer;
  const _producer = kafka.producer({
    createPartitioner: Partitioners.LegacyPartitioner,
  });
  await _producer.connect();
  producer = _producer;
  return producer;
}

export async function produceMessage(message: string) {
  const producer = await createProducer();
  await producer.send({
    topic: "MESSAGE",
    messages: [{ key: `message-${Date.now()}`, value: message }],
  });
  return true;
}

// Messages arrive as the JSON published on Redis: { msg, user }.
export function parseChatMessage(value: string): { text: string; user: string } | null {
  try {
    const { msg, user } = JSON.parse(value);
    if (msg === undefined || msg === null || typeof user !== "string") return null;
    return { text: String(msg), user };
  } catch {
    return null;
  }
}

const RETRY_AFTER_MS = 60 * 1000;

export async function createConsumer() {
  const consumer = kafka.consumer({ groupId: "my-group" });
  await consumer.connect();
  await consumer.subscribe({ topic: "MESSAGE", fromBeginning: true });

  await consumer.run({
    autoCommit: true,
    eachMessage: async ({ message, pause }) => {
      if (!message.value) return;
      const chat = parseChatMessage(message.value.toString());
      if (!chat) {
        // Retrying can't fix a malformed payload: log it and move on.
        console.error("skipping malformed message: " + message.value.toString());
        return;
      }
      try {
        await prismaClient.message.create({ data: chat });
      } catch (error) {
        // Database unavailable: pause this partition and rethrow, so the offset
        // isn't committed and the message is redelivered after the pause.
        console.error("saving message failed, retrying in 60 s", error);
        const resume = pause();
        setTimeout(resume, RETRY_AFTER_MS);
        throw error;
      }
    },
  });
}

export default kafka;
