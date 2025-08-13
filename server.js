const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const jwt = require("jsonwebtoken");
const mongoose = require("mongoose");
const { v4: uuidv4 } = require("uuid");
require("dotenv").config();

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "*", // allow all for testing
    methods: ["GET", "POST"],
  },
  transports: ["websocket", "polling"],
  pingTimeout: 60000,
  pingInterval: 25000,
});

app.use(express.json());

// MongoDB connection
mongoose
  .connect(process.env.MONGODB_URI, {
    bufferCommands: false,
    maxPoolSize: 10,
    serverSelectionTimeoutMS: 5000,
    socketTimeoutMS: 45000,
  })
  .then(() => console.log("MongoDB connected"))
  .catch((err) => {
    console.error("MongoDB connection error:", err);
    process.exit(1);
  });

// Mongoose schemas
const userSchema = new mongoose.Schema(
  { name: String, email: String, passwordHash: String, avatarUrl: String },
  { timestamps: true }
);
const convSchema = new mongoose.Schema(
  {
    roomId: { type: String, required: true, unique: true, default: uuidv4 },
    participants: [{ type: mongoose.Schema.Types.ObjectId, ref: "User" }],
    lastMessageAt: Date,
  },
  { timestamps: true }
);
const messageSchema = new mongoose.Schema(
  {
    conversation: { type: mongoose.Schema.Types.ObjectId, ref: "Conversation" },
    roomId: String,
    from: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
    to: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
    text: String,
    read: { type: Boolean, default: false },
  },
  { timestamps: true }
);

const User = mongoose.models.User || mongoose.model("User", userSchema);
const Conversation =
  mongoose.models.Conversation || mongoose.model("Conversation", convSchema);
const Message =
  mongoose.models.Message || mongoose.model("Message", messageSchema);

// Health check route
app.get("/", (req, res) => {
  res.send("Backend is running");
});

// Map userId -> socketId
const online = new Map();

// JWT authentication for sockets
io.use((socket, next) => {
  try {
    const token = socket.handshake.auth?.token;
    if (!token) return next(new Error("Auth error: token missing"));

    const payload = jwt.verify(token, process.env.JWT_SECRET);
    if (!payload?.sub) return next(new Error("Auth error: invalid token"));

    socket.user = { id: payload.sub, name: payload.name };
    next();
  } catch (err) {
    console.error("Socket auth error:", err);
    next(new Error("Auth error: invalid token"));
  }
});

io.on("connection", (socket) => {
  const userId = socket.user.id;
  console.log("User connected:", userId);
  online.set(userId, socket.id);

  io.emit("online_users", Array.from(online.keys()));

  socket.on("join_room", ({ roomId }) => {
    if (roomId) socket.join(roomId);
  });

  socket.on("private_message", async ({ toUserId, text }) => {
    try {
      if (!toUserId || !text?.trim()) return;
      const fromUserId = new mongoose.Types.ObjectId(userId);
      const toIdObj = new mongoose.Types.ObjectId(toUserId);
      const ids = [userId, toUserId].sort();
      const roomId = ids.join("_");

      let conv = await Conversation.findOne({ roomId });
      if (!conv) {
        conv = await Conversation.create({
          roomId,
          participants: [fromUserId, toIdObj],
        });
      } else {
        conv.lastMessageAt = new Date();
        await conv.save();
      }

      const msg = await Message.create({
        conversation: conv._id,
        roomId,
        from: fromUserId,
        to: toIdObj,
        text: text.trim(),
      });

      socket.join(roomId);
      const toSocketId = online.get(toUserId);
      if (toSocketId) io.sockets.sockets.get(toSocketId)?.join(roomId);

      io.to(roomId).emit("private_message", {
        id: msg._id,
        conversation: conv._id,
        roomId,
        from: userId,
        to: toUserId,
        text: msg.text,
        createdAt: msg.createdAt,
      });
    } catch (err) {
      console.error("Error sending private message:", err);
    }
  });

  socket.on("disconnect", () => {
    online.delete(userId);
    io.emit("online_users", Array.from(online.keys()));
  });
});

const PORT = process.env.PORT || 3001;
server.listen(PORT, () => {
  console.log(`Backend running on port ${PORT}`);
});
