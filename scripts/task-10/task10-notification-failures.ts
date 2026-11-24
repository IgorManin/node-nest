import { closeMongo, connectMongo } from "../../src/mongo/client.ts";

const [messageId, userId, ...extra] = process.argv.slice(2);
if (extra.length) throw new Error("Usage: task10:notification-failures -- [messageId] [userId]");

try {
  const jobs = (await connectMongo()).collection("notification_jobs");
  const filter = {
    status: "failed",
    ...(messageId ? { messageId } : {}),
    ...(userId ? { userId } : {}),
  };
  const count = await jobs.countDocuments(filter);
  if (!messageId) {
    console.log(JSON.stringify({ count }));
  } else {
    const entries = await jobs
      .find(filter, {
        projection: {
          _id: 0,
          eventId: 1,
          messageId: 1,
          chatId: 1,
          userId: 1,
          attempts: 1,
          deadlineAt: 1,
          completedAt: 1,
          failureReason: 1,
          history: 1,
        },
      })
      .sort({ userId: 1 })
      .toArray();
    console.log(JSON.stringify({ count, entries }, null, 2));
  }
} finally {
  await closeMongo();
}
