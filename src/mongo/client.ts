import "dotenv/config";
import { Db, MongoClient } from "mongodb";

const client = new MongoClient(process.env.MONGODB_URL ?? "mongodb://localhost:27017", {
  serverSelectionTimeoutMS: 5_000,
});
export const mongoDb: Db = client.db(process.env.MONGODB_DB ?? "messenger");

let connected = false;
export async function connectMongo(): Promise<Db> {
  if (!connected) {
    await client.connect();
    connected = true;
  }
  return mongoDb;
}
export async function closeMongo(): Promise<void> {
  if (connected) {
    await client.close();
    connected = false;
  }
}
