import http from "node:http";
import path from "node:path";
import { Server } from "socket.io";
import express from "express";
import { kafkaClient } from "./kafka-client.js";
import "dotenv/config";
import ngrok from "@ngrok/ngrok";

async function main() {
  const app = express();
  const server = http.createServer(app);
  const io = new Server(server);
  const PORT = process.env.PORT || 3000;

  // Store active users and their locations
  const activeUsers = new Map();

  const kafkaProducer = kafkaClient.producer();
  await kafkaProducer.connect();

  const kafkaConsumer = kafkaClient.consumer({
    groupId: `socket-server-${PORT}`,
  });
  await kafkaConsumer.connect();

  await kafkaConsumer.subscribe({
    topic: "location-updates",
    fromBeginning: true,
  });
  kafkaConsumer.run({
    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      const data = JSON.parse(message.value.toString());
      console.log("Received message from Kafka:", { data });
      // Broadcast to all connected clients
      io.emit("server:location:update", {
        userId: data.id,
        latitude: data.latitude,
        longitude: data.longitude,
      });
      await heartbeat();
    },
  });

  app.get("/", (req, res) => {
    console.log("Received request");

    return res.sendFile(path.join(process.cwd(), "public", "index.html"));
  });

  ngrok.connect({
    addr: 3000,
    authtoken_from_env: true,
  });
  io.on("connection", (socket) => {
    console.log("A user connected", socket.id);

    // Send all existing users' locations to the newly connected user
    activeUsers.forEach((location, userId) => {
      socket.emit("server:location:update", {
        userId,
        latitude: location.latitude,
        longitude: location.longitude,
      });
    });

    socket.on("disconnect", () => {
      console.log("A user disconnected", socket.id);
      activeUsers.delete(socket.id);
      io.emit("user:disconnected", { userId: socket.id });
    });

    socket.on("clientlocationupdate", (data) => {
      console.log("Received location update from client:", data);

      // Store the location in memory
      activeUsers.set(socket.id, {
        latitude: data.latitude,
        longitude: data.longitude,
      });

      // Broadcast to all connected sockets
      io.emit("server:location:update", {
        userId: socket.id,
        latitude: data.latitude,
        longitude: data.longitude,
      });

      // Also send to Kafka
      kafkaProducer.send({
        topic: "location-updates",
        messages: [
          {
            key: socket.id,
            value: JSON.stringify({
              id: socket.id,
              longitude: data.longitude,
              latitude: data.latitude,
            }),
          },
        ],
      });
    });
  });

  server.listen(3000, () => {
    console.log(`Server running at  http://localhost:3000`);
  });
}
main();
