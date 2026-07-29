/**
 * Fires a random insert / update / delete against the orders collection
 * every 3 seconds. Run this alongside the server and the demo client to
 * watch updates arrive live without touching the REST API at all —
 * proving the change stream reacts to ANY write to the collection,
 * from any source.
 *
 * Usage: npm run simulate
 */
require('dotenv').config();
const mongoose = require('mongoose');
const Order = require('../models/Order');

const CUSTOMERS = ['Ravi Kumar', 'Ananya Das', 'Suresh Patel', 'Priya Nair', 'Amit Sahoo'];
const PRODUCTS = ['Wireless Mouse', 'Mechanical Keyboard', 'USB-C Hub', 'Webcam', 'Monitor Stand'];
const STATUSES = ['pending', 'shipped', 'delivered'];

const pick = (arr) => arr[Math.floor(Math.random() * arr.length)];

async function randomAction() {
  const count = await Order.countDocuments();
  const action = count === 0 ? 'insert' : pick(['insert', 'update', 'delete']);

  if (action === 'insert') {
    const order = await Order.create({
      customer_name: pick(CUSTOMERS),
      product_name: pick(PRODUCTS),
      status: 'pending',
    });
    console.log('Inserted:', order._id.toString());
  } else if (action === 'update') {
    const docs = await Order.find();
    const target = pick(docs);
    target.status = pick(STATUSES);
    await target.save();
    console.log('Updated:', target._id.toString(), '->', target.status);
  } else {
    const docs = await Order.find();
    const target = pick(docs);
    await Order.findByIdAndDelete(target._id);
    console.log('Deleted:', target._id.toString());
  }
}

async function main() {
  await mongoose.connect(process.env.MONGO_URI);
  console.log('Simulator connected. Writing a random change every 3s. Ctrl+C to stop.');
  setInterval(() => {
    randomAction().catch((err) => console.error('Simulate error:', err.message));
  }, 3000);
}

main();
