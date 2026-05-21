import { Kafka } from "kafkajs";
import { kafkaClient } from "./kafka-client.js";

export async function createTopic(topicName) {
  const admin = kafkaClient.admin();

  console.log("Connecting to Kafka...");
  await admin.connect();
  6;
  console.log("Connected to Kafka");

  await admin.createTopics({
    topics: [
      {
        topic: "location-updates",
        numPartitions: 2,
      },
    ],
  });

  await admin.disconnect();
}
