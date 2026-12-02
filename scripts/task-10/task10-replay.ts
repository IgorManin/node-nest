import { prisma } from "../../src/db/prisma.ts";
import { replayAnalytics } from "../../src/kafka/replay-analytics.ts";
import { closeMongo } from "../../src/mongo/client.ts";

const [from, to, ...options] = process.argv.slice(2);
const apply = options.includes("--apply");
const asOfOption = options.find((value) => value.startsWith("--as-of="));
const asOf = asOfOption?.slice("--as-of=".length);
const iso = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,3})?Z$/;
if (
  !iso.test(from ?? "") ||
  !iso.test(to ?? "") ||
  (asOf !== undefined && !iso.test(asOf)) ||
  options.some((value) => value !== "--apply" && value !== asOfOption) ||
  new Set(options).size !== options.length
) {
  console.error(
    "Usage: task10:replay -- <from UTC ISO> <to UTC ISO> [--apply] [--as-of=<fixed UTC ISO>]",
  );
  process.exitCode = 2;
} else {
  try {
    console.log(
      await replayAnalytics(
        { from: new Date(from), to: new Date(to), ...(asOf ? { asOf: new Date(asOf) } : {}) },
        apply,
      ),
    );
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    const cause =
      error instanceof Error && error.cause instanceof Error ? `: ${error.cause.message}` : "";
    console.error(`Analytics replay failed: ${reason}${cause}`);
    process.exitCode = 1;
  } finally {
    await Promise.all([closeMongo(), prisma.$disconnect()]);
  }
}
