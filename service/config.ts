import fs from "fs";

// Load .env when present (Node 20.12+). See .env.example for the variables.
if (fs.existsSync(".env")) process.loadEnvFile(".env");

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`Missing environment variable ${name} (see .env.example)`);
  return value;
}

export const config = {
  port: Number(process.env.PORT ?? 6969),
  kafka: {
    brokers: required("KAFKA_BROKERS").split(",").map((b) => b.trim()),
    username: required("KAFKA_USERNAME"),
    password: required("KAFKA_PASSWORD"),
    caPath: process.env.KAFKA_CA_PATH ?? "./ca.pem",
  },
  redis: {
    host: required("REDIS_HOST"),
    port: Number(process.env.REDIS_PORT ?? 6379),
    username: process.env.REDIS_USERNAME,
    password: process.env.REDIS_PASSWORD,
  },
};
