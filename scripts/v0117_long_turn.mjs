// Extend one settled synthetic turn beyond the 500-item snapshot limit.
// Node's SQLite understands the reference's contentless-delete FTS tables.
import { DatabaseSync } from "node:sqlite";

const [path, thread] = process.argv.slice(2);
const db = new DatabaseSync(path);
const table = "orchestration_v2_projection_turn_items";
const last = db.prepare(`SELECT * FROM ${table} WHERE thread_id=? ORDER BY ordinal DESC LIMIT 1`).get(thread);
const insert = db.prepare(`INSERT INTO ${table}
  (turn_item_id, thread_id, run_id, node_id, ordinal, type, status, updated_at, payload_json)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`);
db.exec("BEGIN");
for (let i = 1; i <= 510; i++) {
  const item = { ...JSON.parse(last.payload_json), id: `extra:${i}`, ordinal: last.ordinal + i };
  if (i === 510) {
    Object.assign(item, { type: "reasoning", text: "**Summary**\n" + "long text ".repeat(40),
                          streaming: false, status: "completed" });
  }
  insert.run(item.id, thread, last.run_id, last.node_id, item.ordinal, item.type,
             item.status, last.updated_at, JSON.stringify(item));
}
db.exec("COMMIT");
db.close();
