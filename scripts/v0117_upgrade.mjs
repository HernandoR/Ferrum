// Build the previous release's database, then let the pinned reference upgrade it.
// Ferrum deliberately opens only the exact supported ledger.
import { createRequire } from "node:module";
import { DatabaseSync } from "node:sqlite";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const [server, filename] = process.argv.slice(2);
const require = createRequire(join(server, "package.json"));
const load = (name) => import(pathToFileURL(require.resolve(name)).href);
const Effect = await load("effect/Effect");
const Layer = await load("effect/Layer");
const NodeServices = await load("@effect/platform-node/NodeServices");
const Sqlite = await load("../../packages/shared/src/nodeSqliteClient.ts");
const { runMigrations } = await load("./src/persistence/Migrations.ts");

async function migrate(toMigrationInclusive) {
  await Effect.runPromise(
    runMigrations({ toMigrationInclusive }).pipe(
      Effect.provide(Sqlite.layer({ filename }).pipe(Layer.provide(NodeServices.layer))),
      Effect.scoped,
    ),
  );
}

await migrate(135);
const db = new DatabaseSync(filename);
db.exec(`
  INSERT INTO orchestration_v2_projection_messages
    (message_id,thread_id,role,streaming,created_at,updated_at,payload_json)
    VALUES ('legacy','legacy','user',0,'2026','2026','{"text":"東京駅 東京"}');
  INSERT INTO scheduled_tasks
    (task_id,title,prompt,enabled,schedule_json,project_id,workspace_strategy_json,
     model_selection_json,runtime_mode,interaction_mode,created_by,creation_source,
     created_at,updated_at,last_run_status,run_count)
    VALUES ('legacy','Legacy','Check',0,'{"type":"interval","everyMs":60000}','legacy',
      '{"type":"root"}','{"instanceId":"codex","model":"fixture"}','full-access','default',
      'user','web','2026-01-01T00:00:00.000Z','2026-01-01T00:00:00.000Z','never',0);
`);
db.close();
await migrate(164);
