import { Kafka } from "kafkajs";

// Create a Kafka client instance
// The clientId is a unique identifier for this client, and brokers is an array of Kafka broker addresses

export const kafkaClient = new Kafka({
  clientId: "toyakafka",
  brokers: ["localhost:9092"],
});
