const express = require("express");
const app = express();
const http = require("http");
const server = http.createServer(app);
const { Server } = require("socket.io");
const Redis = require("ioredis");
import { createConsumer } from "./service/kafka";
import { produceMessage } from "./service/kafka";

createConsumer();

const pub = new Redis({
  host: "caching-26cf1690-chatter-box.g.aivencloud.com",
  port: 25664,
  username: "default",
  password: "AVNS_vcs8bDhXE1dvcszf8qB",
});
const sub = pub.duplicate();

const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"],
  },
});

sub.subscribe("MESSAGE");

let users: string[] = [];

io.on("connection", (socket: any) => {
  console.log("a user connected");

  socket.on("disconnect", () => {
    users = users.filter((user) => user !== socket.id);
    io.emit("usersArray", users);
    console.log("user disconnected");
  });

  socket.on("message", async (msg: any) => {
    console.log("message: " + msg);
    await pub.publish("MESSAGE", JSON.stringify({ msg, user: socket.id }));
  });

  socket.on("users", (data: any) => {
    users = [...users, data];
    console.log(users);
    io.emit("usersArray", users);
  });
});

sub.on("message", async (channel: string, message: any) => {
  if (channel !== "MESSAGE") return;

  console.log("message: " + message);
  const { msg, user } = JSON.parse(message);
  io.emit("message", { msg, user });
  await produceMessage(message);
  console.log("Message produced");
});

server.listen(6969, () => {
  console.log("listening on *:6969");
});
