// Migrates the statev2 migration fixture with the reference server's own migrator and prints
// what it left, for tests/fixtures/statev2_migration/expected.json.
// Usage: node scripts/reference_statev2_migrate.mjs <reference checkout> <empty dir> <out.json>
//
// The fixture (schema_119.sql and seed.sql) is a home at migration 119. It is migrated from 119,
// and from intermediate ledgers after the reference first migrates it that far. All results must be
// the same, and are written as one dump (see `dump`, which src/statev2/migrate_tests.rs mirrors).
import { pathToFileURL } from "node:url";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import { DatabaseSync } from "node:sqlite";
import { createRequire } from "node:module";
import { isDeepStrictEqual } from "node:util";

const [checkout, directory, output] = process.argv.slice(2).map((arg) => NodePath.resolve(arg));
const fixture = NodePath.join(import.meta.dirname, "..", "tests/fixtures/statev2_migration");
const server = NodePath.join(checkout, "apps/server");
const requireFromServer = createRequire(NodePath.join(server, "package.json"));
const fromServer = (specifier) => import(pathToFileURL(requireFromServer.resolve(specifier)).href);

const Effect = await fromServer("effect/Effect");
const Layer = await fromServer("effect/Layer");
const SqlClient = await fromServer("effect/sql/SqlClient");
const Migrations = await import(pathToFileURL(NodePath.join(server, "src/persistence/Migrations.ts")).href);
const NodeSqliteClient = await import(
  pathToFileURL(NodePath.join(checkout, "packages/shared/src/nodeSqliteClient.ts")).href
);

// Sqlite.ts's setup, migrating through `through` (the reference's head when undefined).
const migrate = (dbPath, through) =>
  Effect.runPromise(
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql`PRAGMA busy_timeout = 5000;`;
      yield* sql`PRAGMA foreign_keys = ON;`;
      yield* sql`PRAGMA journal_mode = WAL;`;
      yield* sql`PRAGMA synchronous = NORMAL;`;
      yield* sql`PRAGMA checkpoint_fullfsync = ON;`;
      yield* sql`PRAGMA temp_store = MEMORY;`;
      yield* sql.unsafe(`PRAGMA journal_size_limit = ${128 * 1024 * 1024};`);
      yield* Migrations.runMigrations({ toMigrationInclusive: through });
      const statTables = yield* sql`SELECT 1 FROM sqlite_schema WHERE name = 'sqlite_stat1'`;
      if (statTables.length > 0) {
        yield* sql`DELETE FROM sqlite_stat1;`;
        yield* sql`ANALYZE sqlite_schema;`;
      }
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: dbPath })), Effect.scoped),
  );

const read = (name) => NodeFS.readFileSync(NodePath.join(fixture, name), "utf8");

function create(dbPath) {
  const db = new DatabaseSync(dbPath);
  db.exec("PRAGMA journal_mode = WAL;");
  db.exec(`BEGIN; ${read("schema_119.sql")} COMMIT;`);
  db.exec(`BEGIN; ${read("seed.sql")} COMMIT;`);
  db.close();
}

const value = (v) =>
  v instanceof Uint8Array ? { blob: Buffer.from(v).toString("hex") } : typeof v === "bigint" ? Number(v) : v;

/** Every schema object in creation order, and every ordinary table's rows in a fixed order. */
function dump(dbPath) {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  const schema = db
    .prepare("SELECT type, name, tbl_name, sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY rowid")
    .all()
    .map((row) => [row.type, row.name, row.tbl_name, row.sql]);
  const rows = {};
  for (const [type, name, , sql] of schema) {
    if (type !== "table" || sql.startsWith("CREATE VIRTUAL TABLE")) continue;
    const columns =
      name === "effect_sql_migrations"
        ? ["migration_id", "name"]
        : db.prepare(`SELECT name FROM pragma_table_info('${name}')`).all().map((row) => row.name);
    const select = columns.map((column) => `"${column}"`).join(", ");
    const order = columns.map((_, index) => index + 1).join(", ");
    const statement = db.prepare(`SELECT ${select} FROM "${name}" ORDER BY ${order}`);
    statement.setReturnArrays(true);
    rows[name] = statement.all().map((row) => row.map(value));
  }
  db.close();
  return { schema, rows };
}

const dumps = [];
for (const start of [119, 120, 121, 133, 135, 164, 180, 184]) {
  const dbPath = NodePath.join(directory, `from-${start}.sqlite`);
  create(dbPath);
  if (start > 119) await migrate(dbPath, start);
  await migrate(dbPath, undefined);
  dumps.push(dump(dbPath));
}
if (!dumps.every((other) => isDeepStrictEqual(other, dumps[0]))) {
  throw new Error("the reference left different databases depending on the starting migration");
}
NodeFS.writeFileSync(output, JSON.stringify(dumps[0], null, 1) + "\n");
