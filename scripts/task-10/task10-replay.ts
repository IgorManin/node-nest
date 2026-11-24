import { prisma } from "../../src/db/prisma.ts";
import { replayAnalytics } from "../../src/kafka/replay-analytics.ts";
import { closeMongo } from "../../src/mongo/client.ts";

const [from, to, option, ...extra] = process.argv.slice(2);
const iso = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,3})?Z$/;
if (
  !iso.test(from ?? "") ||
  !iso.test(to ?? "") ||
  (option && option !== "--apply") ||
  extra.length
) {
  console.error("Usage: task10:replay -- <from UTC ISO> <to UTC ISO> [--apply]");
  process.exitCode = 2;
} else {
  try {
    console.log(
      await replayAnalytics({ from: new Date(from), to: new Date(to) }, option === "--apply"),
    );
  } catch (error) {
    console.error("Analytics replay failed", error);
    process.exitCode = 1;
  } finally {
    await Promise.all([closeMongo(), prisma.$disconnect()]);
  }
}
