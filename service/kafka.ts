import { Kafka, Producer } from "kafkajs";
import fs from "fs";
import path from "path";
import { prismaClient } from "./prisma";
const { Partitioners } = require("kafkajs");

const kafka = new Kafka({
  brokers: ["kafka-27c676a3-chatter-box.g.aivencloud.com:25677"],
  ssl: {
    ca: [fs.readFileSync(path.resolve("./ca.pem"), "utf-8")],
  },
  sasl: {
    mechanism: "plain",
    username: "avnadmin",
    password: "AVNS_hk6N8oMEclO5gbNQEm_",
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

export async function createConsumer() {
  const consumer = kafka.consumer({ groupId: "my-group" });
  await consumer.connect();
  await consumer.subscribe({ topic: "MESSAGE", fromBeginning: true });

  await consumer.run({
    autoCommit: true,
    eachMessage: async ({ message }) => {
      console.log("message: " + message.value);
      if (!message.value) return;
      try {
        await prismaClient.message.create({
          data: {
            text: message.value?.toString(),
          },
        });
      } catch (error) {
        console.log(error);
        setTimeout(() => {
          consumer.resume([{ topic: "MESSAGE" }]);
        }, 60 * 1000);
      }
    },
  });
}

export default kafka;
