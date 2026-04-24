const express = require("express")
const http = require("http")
const cors = require("cors")
const { Server } = require("socket.io")
const axios = require("axios")
require("dotenv").config()

const { createClient } = require("@supabase/supabase-js")
const { verifyToken } = require("@clerk/clerk-sdk-node")

const app = express()
app.use(cors())
app.use(express.json())

const server = http.createServer(app)

const io = new Server(server, {
  cors: {
    origin: "*"
  }
})

const supabase = createClient(
  process.env.SUPABASE_URL,
  process.env.SUPABASE_SERVICE_KEY
)

let queue = []

// ---------- SUPABASE HELPERS ----------

async function upsertUser(userId, username) {
  const { error } = await supabase
    .from("users")
    .upsert([
      {
        id: userId,
        username: username || "anonymous"
      }
    ])

  if (error) console.log("User upsert error:", error)
}

async function saveMatch(user1, user2, roomUrl) {
  const { error } = await supabase
    .from("matches")
    .insert([
      {
        user1_id: user1,
        user2_id: user2,
        room_url: roomUrl
      }
    ])

  if (error) console.log("Match save error:", error)
}

async function saveConnection(user1, user2) {
  const { error } = await supabase
    .from("connections")
    .insert([
      {
        user1_id: user1,
        user2_id: user2
      }
    ])

  if (error) console.log("Connection save error:", error)
}

// ---------- DAILY ROOM ----------

async function createDailyRoom() {
  const res = await axios.post(
    "https://api.daily.co/v1/rooms",
    {
      properties: {
        enable_chat: true,
        enable_video: true,
        exp: Math.floor(Date.now() / 1000) + 300
      }
    },
    {
      headers: {
        Authorization: `Bearer ${process.env.DAILY_API_KEY}`,
        "Content-Type": "application/json"
      }
    }
  )

  return res.data.url
}

// ---------- SOCKET LOGIC ----------

io.on("connection", (socket) => {

  socket.on("join_queue", async ({ token, userId, username }) => {
    try {
      const verified = await verifyToken(token, {
        secretKey: process.env.CLERK_SECRET_KEY
      })

      if (!verified) {
        return socket.emit("error", "unauthorized")
      }

      socket.userId = userId

      await upsertUser(userId, username)

      queue.push(socket)

      if (queue.length >= 2) {
        const userA = queue.shift()
        const userB = queue.shift()

        const roomUrl = await createDailyRoom()

        userA.join(roomUrl)
        userB.join(roomUrl)

        io.to(userA.id).emit("matched", { roomUrl, partnerId: userB.userId })
        io.to(userB.id).emit("matched", { roomUrl, partnerId: userA.userId })

        await saveMatch(userA.userId, userB.userId, roomUrl)

        let time = 120

        const timer = setInterval(() => {
          time--

          io.to(roomUrl).emit("timer", time)

          if (time <= 0) {
            clearInterval(timer)
            io.to(roomUrl).emit("end_call")
          }
        }, 1000)
      }

    } catch (err) {
      console.log(err)
      socket.emit("error", "server error")
    }
  })

  socket.on("connect_users", async ({ user1, user2 }) => {
    await saveConnection(user1, user2)
  })

  socket.on("disconnect", () => {
    queue = queue.filter(s => s.id !== socket.id)
  })
})

// ---------- HEALTH CHECK ----------

app.get("/", (req, res) => {
  res.send("Rando backend running")
})

// ---------- START SERVER ----------

server.listen(process.env.PORT, () => {
  console.log("Server running on port", process.env.PORT)
})