const express = require("express");
const app = express();
const http = require("http");
const server = http.createServer(app);
const { Server } = require("socket.io");
const Redis = require("ioredis");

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

let users = [];

app.get("/", (req, res) => {
  res.sendFile(__dirname + "/index.html");
});

io.on("connection", (socket) => {
  console.log("a user connected");

  socket.on("disconnect", () => {
    users = users.filter((user) => user !== socket.id);
    io.emit("usersArray", users);
    console.log("user disconnected");
  });

  socket.on("message", async (msg) => {
    console.log("message: " + msg);
    await pub.publish("MESSAGE", JSON.stringify({ msg, user: socket.id }));
  });

  socket.on("users", (data) => {
    users = [...users, data];
    console.log(users);
    io.emit("usersArray", users);
  });
});

sub.on("message", (channel, message) => {
  if (channel !== "MESSAGE") return;

  console.log("message: " + message);
  const { msg, user } = JSON.parse(message);
  io.emit("message", { msg, user });
});

server.listen(6969, () => {
  console.log("listening on *:6969");
});
