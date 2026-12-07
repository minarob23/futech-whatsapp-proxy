import { BufferJSON, initAuthCreds, proto } from '@whiskeysockets/baileys';
import { MongoClient } from 'mongodb';

const CREDS_DOC_ID = 'creds';
const DEFAULT_MONGO_BATCH_SIZE = 500;

function getKeyDocId(type, id) {
  return `${type}:${id}`;
}

function serializeValue(value) {
  return JSON.stringify(value, BufferJSON.replacer);
}

function deserializeValue(raw, logger, docId) {
  if (typeof raw !== 'string' || !raw) return null;
  try {
    return JSON.parse(raw, BufferJSON.reviver);
  } catch (err) {
    logger?.warn({ err, docId }, 'Failed to parse auth document from MongoDB; ignoring');
    return null;
  }
}

/**
 * Creates a Baileys-compatible auth state backed by any MongoDB-like collection.
 * Separated from MongoClient creation so it can be unit tested cleanly.
 * @param {object} collection
 * @param {object} [options]
 * @param {number} [options.batchSize=500]
 * @param {object} [options.logger]
 */
export async function createMongoAuthStateFromCollection(
  collection,
  { batchSize = DEFAULT_MONGO_BATCH_SIZE, logger } = {}
) {
  const safeBatchSize = Math.max(1, batchSize);
  let writeChain = Promise.resolve();

  const enqueueWrite = (fn) => {
    const run = writeChain.then(fn, fn);
    writeChain = run.catch(() => {});
    return run;
  };

  const credsDoc = await collection.findOne({ _id: CREDS_DOC_ID });
  const creds =
    (credsDoc?.data ? deserializeValue(credsDoc.data, logger, CREDS_DOC_ID) : null) ||
    initAuthCreds();

  return {
    state: {
      creds,
      keys: {
        async get(type, ids) {
          const data = {};
          if (!Array.isArray(ids) || ids.length === 0) {
            return data;
          }

          for (const id of ids) {
            data[id] = null;
          }

          for (let i = 0; i < ids.length; i += safeBatchSize) {
            const slice = ids.slice(i, i + safeBatchSize);
            const docIds = slice.map((id) => getKeyDocId(type, id));
            const docs = await collection.find({ _id: { $in: docIds } }).toArray();
            const prefix = `${type}:`;

            for (const doc of docs) {
              if (!doc?._id || !doc._id.startsWith(prefix)) continue;
              const id = doc._id.slice(prefix.length);
              let value = deserializeValue(doc.data, logger, doc._id);
              if (type === 'app-state-sync-key' && value) {
                value = proto.Message.AppStateSyncKeyData.fromObject(value);
              }
              data[id] = value;
            }
          }

          return data;
        },

        async set(data) {
          if (!data || typeof data !== 'object') return;
          return enqueueWrite(async () => {
            const ops = [];
            const now = new Date();

            for (const category of Object.keys(data)) {
              const entries = data[category];
              if (!entries || typeof entries !== 'object') continue;

              for (const id of Object.keys(entries)) {
                const value = entries[id];
                const docId = getKeyDocId(category, id);
                if (value) {
                  ops.push({
                    updateOne: {
                      filter: { _id: docId },
                      update: {
                        $set: {
                          data: serializeValue(value),
                          category,
                          updatedAt: now,
                        },
                      },
                      upsert: true,
                    },
                  });
                } else {
                  ops.push({
                    deleteOne: {
                      filter: { _id: docId },
                    },
                  });
                }
              }
            }

            for (let i = 0; i < ops.length; i += safeBatchSize) {
              const slice = ops.slice(i, i + safeBatchSize);
              await collection.bulkWrite(slice, { ordered: false });
            }
          });
        },

        async clear() {
          return enqueueWrite(async () => {
            await collection.deleteMany({ _id: { $ne: CREDS_DOC_ID } });
          });
        },
      },
    },

    async saveCreds() {
      return enqueueWrite(async () => {
        await collection.updateOne(
          { _id: CREDS_DOC_ID },
          {
            $set: {
              data: serializeValue(creds),
              category: 'creds',
              updatedAt: new Date(),
            },
          },
          { upsert: true }
        );
      });
    },
  };
}

/**
 * Connects to MongoDB and initializes persistent Baileys auth storage.
 * Ideal for ephemeral container hosts such as Hugging Face Spaces.
 * @param {object} options
 */
export async function useMongoAuthState({
  uri,
  dbName = 'futech_whatsapp',
  collectionName = 'baileys_auth',
  batchSize = DEFAULT_MONGO_BATCH_SIZE,
  logger,
}) {
  if (!uri || typeof uri !== 'string') {
    throw new Error('MONGODB_URI is required when using MongoDB auth storage');
  }

  const client = new MongoClient(uri);
  await client.connect();

  try {
    const db = client.db(dbName || 'futech_whatsapp');
    const collection = db.collection(collectionName || 'baileys_auth');
    const authState = await createMongoAuthStateFromCollection(collection, { batchSize, logger });

    logger?.info(
      { dbName: db.databaseName, collectionName: collection.collectionName },
      'Connected to MongoDB auth store'
    );

    return {
      ...authState,
      async close() {
        await client.close();
      },
    };
  } catch (err) {
    await client.close().catch(() => {});
    throw err;
  }
}
