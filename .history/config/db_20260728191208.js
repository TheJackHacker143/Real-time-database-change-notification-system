const mongoose = require('mongoose');

/**
 * Connects to MongoDB.
 * NOTE: The connection URI must point to a replica set (?replicaSet=rs0).
 * Change Streams read from the oplog, which standalone MongoDB instances
 * don't maintain — this is the single most common setup mistake.
 */
async function connectDB() {
  try {
    const conn = await mongoose.connect(process.env.MONGO_URI);
    console.log(`MongoDB connected -> ${conn.connection.host}/${conn.connection.name}`);
    return conn;
  } catch (err) {
    console.error('MongoDB connection failed:', err.message);
    process.exit(1);
  }
}

module.exports = connectDB;
