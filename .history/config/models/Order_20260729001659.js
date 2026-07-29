const mongoose = require('mongoose');

/**
 * Maps to the 'orders' table described in the assignment:
 * id, customer_name, product_name, status, updated_at
 *
 * Mongo gives us `_id` for free instead of an auto-increment `id`,
 * and `timestamps` below auto-manages created_at / updated_at.
 */
const orderSchema = new mongoose.Schema(
  {
    customer_name: { type: String, required: true, trim: true },
    product_name: { type: String, required: true, trim: true },
    status: {
      type: String,
      enum: ['pending', 'shipped', 'delivered'],
      default: 'pending',
    },
  },
  {
    timestamps: { createdAt: 'created_at', updatedAt: 'updated_at' },
  }
);

module.exports = mongoose.model('Order', orderSchema);
