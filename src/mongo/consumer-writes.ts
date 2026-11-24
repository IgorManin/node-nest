import type { CollectionOptions } from "mongodb";

export const consumerWrites = {
  writeConcern: { w: "majority", journal: true },
  timeoutMS: 5_000,
} satisfies CollectionOptions;
