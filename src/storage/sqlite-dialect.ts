import { CompiledQuery, SqliteAdapter, SqliteDialect } from 'kysely';
import type { DatabaseConnection, Driver } from 'kysely';
import type Database from 'better-sqlite3';
import { setTimeout as delay } from 'node:timers/promises';

// SQLite's synchronous busy handler would block the event loop while another
// connection on the same loop is waiting to finish its transaction.
export class RetryingSqliteDialect extends SqliteDialect {
  readonly #database: Database.Database;
  readonly #signal: AbortSignal | undefined;

  constructor(config: { readonly database: Database.Database; readonly signal?: AbortSignal }) {
    super(config);
    this.#database = config.database;
    this.#signal = config.signal;
  }

  override createAdapter(): SqliteAdapter {
    return new TransactionalSqliteAdapter();
  }

  async visitRows<Row>(query: CompiledQuery<Row>, visit: (row: Row) => void): Promise<void> {
    const deadline = Date.now() + 10_000;
    let waitMs = 2;
    for (;;) {
      this.#signal?.throwIfAborted();
      let visited = false;
      try {
        const statement = this.#database.prepare<unknown[], Row>(query.sql);
        for (const row of statement.iterate(...query.parameters)) {
          visited = true;
          visit(row);
        }
        return;
      } catch (error) {
        const code = (error as { code?: string } | null)?.code;
        if (visited || code !== 'SQLITE_BUSY' || Date.now() >= deadline) throw error;
        await delay(waitMs + Math.floor(Math.random() * waitMs), undefined,
          this.#signal === undefined ? undefined : { signal: this.#signal });
        waitMs = Math.min(100, waitMs * 2);
      }
    }
  }

  override createDriver(): Driver {
    const driver = super.createDriver();
    const database = this.#database;
    const signal = this.#signal;
    return new Proxy(driver, {
      get(target, property) {
        if (property === 'beginTransaction') {
          return async (connection: DatabaseConnection) => {
            await connection.executeQuery(CompiledQuery.raw('begin immediate'));
          };
        }
        if (property === 'rollbackTransaction') {
          return async (connection: DatabaseConnection) => {
            // SQLite can roll back a transaction itself after certain errors.
            if (database.inTransaction) await target.rollbackTransaction(connection);
          };
        }
        if (property === 'acquireConnection') {
          return async (...args: Parameters<Driver['acquireConnection']>) => {
            const connection = await target.acquireConnection(...args);
            return new Proxy(connection, {
              get(connectionTarget, connectionProperty) {
                if (connectionProperty === 'executeQuery') {
                  return async (...queryArgs: Parameters<DatabaseConnection['executeQuery']>) => {
                    const deadline = Date.now() + 10_000;
                    const wasInTransaction = database.inTransaction;
                    let waitMs = 2;
                    for (;;) {
                      signal?.throwIfAborted();
                      try {
                        return await connectionTarget.executeQuery(...queryArgs);
                      } catch (error) {
                        const code = (error as { code?: string } | null)?.code;
                        if (code !== 'SQLITE_BUSY' || Date.now() >= deadline ||
                            (wasInTransaction && !database.inTransaction)) throw error;
                        await delay(waitMs + Math.floor(Math.random() * waitMs), undefined,
                          signal === undefined ? undefined : { signal });
                        waitMs = Math.min(100, waitMs * 2);
                      }
                    }
                  };
                }
                const value = Reflect.get(connectionTarget, connectionProperty, connectionTarget);
                return typeof value === 'function' ? value.bind(connectionTarget) : value;
              },
            });
          };
        }
        const value = Reflect.get(target, property, target);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
  }
}

class TransactionalSqliteAdapter extends SqliteAdapter {
  override get supportsTransactionalDdl(): boolean {
    return true;
  }
}
