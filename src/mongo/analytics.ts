import { eventsCollection } from "./events.ts";

const dailyPipeline = (from: Date, to: Date) => [
  { $match: { type: "message.sent", createdAt: { $gte: from, $lt: to } } },
  {
    $group: {
      _id: {
        userId: "$userId",
        day: { $dateToString: { format: "%Y-%m-%d", date: "$createdAt", timezone: "UTC" } },
      },
      count: { $sum: 1 },
    },
  },
  { $sort: { "_id.day": 1, "_id.userId": 1 } },
  { $project: { _id: 0, userId: "$_id.userId", day: "$_id.day", count: 1 } },
];
export async function messagesPerUserPerDay(from: Date, to: Date) {
  return (await eventsCollection()).aggregate(dailyPipeline(from, to)).toArray();
}
export async function topChats(now: Date) {
  return (await eventsCollection())
    .aggregate([
      {
        $match: {
          type: "message.sent",
          createdAt: { $gte: new Date(now.getTime() - 7 * 86400000), $lt: now },
        },
      },
      {
        $group: {
          _id: "$chatId",
          messageCount: { $sum: 1 },
          lastMessageAt: { $max: "$createdAt" },
        },
      },
      { $sort: { messageCount: -1, _id: 1 } },
      { $limit: 5 },
      { $project: { _id: 0, chatId: "$_id", messageCount: 1, lastMessageAt: 1 } },
    ])
    .toArray();
}
export async function averageSentReadLatency() {
  return (await eventsCollection())
    .aggregate([
      { $match: { type: "message.sent" } },
      {
        $lookup: {
          from: "events",
          let: { mid: "$messageId" },
          pipeline: [
            {
              $match: {
                $expr: {
                  $and: [{ $eq: ["$type", "message.read"] }, { $eq: ["$messageId", "$$mid"] }],
                },
              },
            },
            { $sort: { createdAt: 1 } },
            { $limit: 1 },
          ],
          as: "reads",
        },
      },
      { $unwind: "$reads" },
      { $set: { latencyMs: { $subtract: ["$reads.createdAt", "$createdAt"] } } },
      { $match: { latencyMs: { $gte: 0 } } },
      {
        $group: {
          _id: "$chatId",
          averageLatencyMs: { $avg: "$latencyMs" },
          pairedMessages: { $sum: 1 },
        },
      },
      { $sort: { averageLatencyMs: 1, _id: 1 } },
      { $project: { _id: 0, chatId: "$_id", averageLatencyMs: 1, pairedMessages: 1 } },
    ])
    .toArray();
}
