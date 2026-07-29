const Order = require('../models/Order');

/**
 * Opens a MongoDB Change Stream on the orders collection and pushes every
 * insert / update / delete straight to connected Socket.io clients.
 *
 * Why this approach instead of polling:
 * - The DB driver maintains a long-lived cursor over the oplog. There is
 *   no "SELECT * FROM orders WHERE updated_at > lastCheck" running on a
 *   timer, so there's zero wasted read load when nothing has changed.
 * - Change events arrive within milliseconds of the write, not on the
 *   next poll tick — true real-time instead of "near real-time".
 * - It scales independently of the number of connected clients: one
 *   change stream feeds however many sockets are attached to `io`.
 *
 * Resume tokens (see resumeAfter below) let a restarted service pick up
 * exactly where it left off instead of missing writes that happened
 * while it was down — important for correctness, not just a nice-to-have.
 */
function initOrderChangeStream(io, { resumeToken } = {}) {
  const options = { fullDocument: 'updateLookup' };
  if (resumeToken) options.resumeAfter = resumeToken;

  const changeStream = Order.watch([], options);
  let lastResumeToken = resumeToken || null;

  changeStream.on('change', (change) => {
    const { operationType, documentKey, fullDocument, updateDescription, _id } = change;
    lastResumeToken = _id;

    const payload = {
      operationType,
      id: documentKey._id,
    };

    if (operationType === 'insert' || operationType === 'replace') {
      payload.order = fullDocument;
    } else if (operationType === 'update') {
      payload.order = fullDocument;
      payload.changedFields = updateDescription?.updatedFields;
      payload.removedFields = updateDescription?.removedFields;
    }
    // 'delete' events only ever carry documentKey._id — fullDocument is
    // gone by definition, so the client just needs the id to remove it.

    console.log(`[ChangeStream] ${operationType} -> order ${documentKey._id}`);
    io.emit('order:change', payload);
  });

  changeStream.on('error', (err) => {
    console.error('[ChangeStream] error:', err.message);
    // In production: back off and reopen the stream using lastResumeToken
    // instead of letting the process silently stop receiving updates.
  });

  changeStream.on('close', () => {
    console.warn('[ChangeStream] stream closed');
  });

  return {
    changeStream,
    getResumeToken: () => lastResumeToken,
  };
}

module.exports = initOrderChangeStream;
