require('dotenv').config();

const path = require('path');
const http = require('http');
const express = require('express');
const cors = require('cors');
const { Server } = require('socket.io');

const connectDB = require('./config/db');
const Order = require('./models/Order');
const initOrderChangeStream = require('./services/changeStreamService');

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' } });

// --- Plain REST endpoints -------------------------------------------------
// These exist only so you have an easy way to create/modify/delete orders
// (e.g. from Postman or the demo page) to trigger the change stream.
// The real-time delivery below does NOT depend on these routes at all —
// even a change made directly in mongosh will reach connected clients.

app.get('/api/orders', async (req, res) => {
  const orders = await Order.find().sort({ updated_at: -1 });
  res.json(orders);
});

app.post('/api/orders', async (req, res) => {
  try {
    const order = await Order.create(req.body);
    res.status(201).json(order);
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

app.put('/api/orders/:id', async (req, res) => {
  try {
    const order = await Order.findByIdAndUpdate(req.params.id, req.body, {
      new: true,
      runValidators: true,
    });
    if (!order) return res.status(404).json({ error: 'Order not found' });
    res.json(order);
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

app.delete('/api/orders/:id', async (req, res) => {
  const order = await Order.findByIdAndDelete(req.params.id);
  if (!order) return res.status(404).json({ error: 'Order not found' });
  res.status(204).send();
});

// --- Socket.io wiring ------------------------------------------------------

io.on('connection', (socket) => {
  console.log(`Client connected: ${socket.id} (${io.engine.clientsCount} total)`);
  socket.on('disconnect', () => {
    console.log(`Client disconnected: ${socket.id}`);
  });
});

// --- Boot --------------------------------------------------------------

const PORT = process.env.PORT || 4000;

connectDB().then(() => {
  initOrderChangeStream(io);
  server.listen(PORT, () => {
    console.log(`Server listening on http://localhost:${PORT}`);
  });
});
