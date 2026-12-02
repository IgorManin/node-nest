import { AsyncLocalStorage } from "node:async_hooks";
import type pg from "pg";
import { PrismaPg } from "@prisma/adapter-pg";

/** Prisma7.8 discarded-start cleanup calls tx.rollback directly, while pg's
 * non-phantom rollback only releases its connection. Execute the missing SQL
 * before release. Normal engine COMMIT/ROLLBACK must not run twice.
 */
export function safePgAdapter(pool: pg.Pool) {
  const starts = new AsyncLocalStorage<{ connection?: pg.PoolClient }>();
  // Capture the exact checkout, including queued/concurrent starts. Binding all
  // other methods preserves pg's normal pool behavior and callback overloads.
  const adapterPool = new Proxy(pool, {
    get(target, property) {
      const context = starts.getStore();
      if (property === "connect" && context) {
        return async () => {
          const connection = await target.connect();
          context.connection = connection;
          return connection;
        };
      }
      const value = Reflect.get(target, property, target);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
  const factory = new PrismaPg(adapterPool, { disposeExternalPool: true });
  const connect = factory.connect.bind(factory);
  factory.connect = async () => {
    const adapter = await connect();
    const start = adapter.startTransaction.bind(adapter);
    adapter.startTransaction = async (...args) => {
      const context: { connection?: pg.PoolClient } = {};
      const transaction = await starts.run(context, () => start(...args));
      if (transaction.options.usePhantomQuery) return transaction;
      const connection = context.connection;
      if (!connection) throw new Error("pg adapter transaction checkout was not captured");
      let ended = false;
      const execute = transaction.executeRaw.bind(transaction);
      transaction.executeRaw = async (query) => {
        const result = await execute(query);
        if (/^\s*(COMMIT|ROLLBACK)\s*;?\s*$/i.test(query.sql)) ended = true;
        return result;
      };
      const rollback = transaction.rollback.bind(transaction);
      transaction.rollback = async () => {
        let failed = false;
        try {
          if (!ended) {
            await execute({ sql: "ROLLBACK", args: [], argTypes: [] });
            ended = true;
            if (process.env.TASK10_DIAGNOSTICS === "true")
              console.log(JSON.stringify({ kind: "pg-discarded-start-cleanup", at: new Date() }));
          }
        } catch (error) {
          failed = true;
          throw error;
        } finally {
          if (!failed) {
            await rollback();
          } else {
            // Keep adapter listener cleanup, but pg release(true) removes the
            // uncertain connection instead of exposing it to the next request.
            const release = connection.release;
            let released = false;
            connection.release = () => {
              if (released) return;
              released = true;
              release.call(connection, true);
            };
            try {
              await rollback();
            } finally {
              if (!released) connection.release();
              connection.release = release;
            }
          }
        }
      };
      return transaction;
    };
    return adapter;
  };
  return factory;
}
