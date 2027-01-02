#!/usr/bin/env python3
"""The Not3 fork's additions to the contracts generated from the T3 Code reference.

contracts/fork-additions.json lists them. `apply` adds them to the generated contracts, and
`same_json` compares an original server's JSON with Ferrum's once Ferrum's fork-only settings are
removed. Run with `--check` to confirm that removing the additions from the committed contracts
and applying them again gives the committed files.
"""
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
ADDITIONS = json.loads((ROOT / "contracts/fork-additions.json").read_text())
# These optional flags are compared individually by peer_link_parity, with a
# reason for each omission in parity_gaps.json. The reference only advertises
# pre-created worktrees off macOS.
OPTIONAL_CAPABILITY_GAPS = (
    "cloudMintKeyManifests", "deleteOldToolCalls", "fastWorktreeCheckout", "telemetryTiers",
    *(("createWorktreeAhead",) if sys.platform != "darwin" else ()),
)
SETTINGS_PATHS = [tuple(entry["path"]) for entry in ADDITIONS["settings"]]
# The schema graphs of contracts/settings.json a settings field is in, and where settings start.
GRAPHS = {"settings": (), "patch": (), "request": ("patch",)}
NODES_START = ',\n"nodes":[\n'
NODES_END = "\n]}\n"


def _line(node):
    return json.dumps(node, ensure_ascii=False, separators=(",", ":"))


class SettingsSchema:
    """contracts/settings.json as scripts/read_settings_schema.mjs writes it: a header, then one
    schema node per line. Only the lines of changed nodes are written again."""

    def __init__(self, text):
        head, found, body = text.partition(NODES_START)
        if not found or not body.endswith(NODES_END):
            raise ValueError("contracts/settings.json is not in the generated layout")
        self.head = head
        self.header = json.loads(head + "}")
        self.lines = body[: -len(NODES_END)].split(",\n")
        self.nodes = [json.loads(line) for line in self.lines]

    def text(self):
        return self.head + NODES_START + ",\n".join(self.lines) + NODES_END

    def forms(self, node_id):
        """The object nodes `node_id` decodes as: itself, its encoded form and union members."""
        node = self.nodes[node_id]
        found = [node_id] if "fields" in node else []
        for child in [node["source"]] if "source" in node else []:
            found += self.forms(child)
        for member in node.get("members", []):
            found += self.forms(member)
        return found

    def parents(self, path):
        """Every object node that holds the field at `path`, in every graph that has the field."""
        found = []
        for graph, prefix in GRAPHS.items():
            current = self.forms(self.header[graph])
            for key in prefix + path[:-1]:
                current = [form for node_id in current for name, child in self.nodes[node_id]["fields"]
                           if name == key for form in self.forms(child)]
            if not current:
                raise ValueError(f"{graph} has no object at {'.'.join(prefix + path[:-1])}")
            found += [node_id for node_id in current if node_id not in found]
        return found

    def _set_fields(self, node_id, fields):
        self.nodes[node_id]["fields"] = fields
        self.lines[node_id] = _line(self.nodes[node_id])

    def add(self, path, like):
        """Add `path`'s last key after the other fields of each object that holds it, with the
        node of its sibling `like`. A field already there is left as it is."""
        for node_id in self.parents(path):
            fields = self.nodes[node_id]["fields"]
            names = [name for name, _ in fields]
            if path[-1] in names:
                continue
            if like not in names:
                raise ValueError(f"node {node_id} at {'.'.join(path[:-1])} has no {like} field")
            self._set_fields(node_id, fields + [[path[-1], fields[names.index(like)][1]]])

    def remove(self, path):
        for node_id in self.parents(path):
            fields = self.nodes[node_id]["fields"]
            self._set_fields(node_id, [field for field in fields if field[0] != path[-1]])


def apply(contracts=ROOT / "contracts"):
    """Add the fork's settings to a freshly generated contracts/settings.json."""
    path = Path(contracts) / "settings.json"
    schema = SettingsSchema(path.read_text(encoding="utf-8"))
    for entry in ADDITIONS["settings"]:
        schema.add(tuple(entry["path"]), entry["like"])
    path.write_text(schema.text(), encoding="utf-8")


def _normalize_branch_default(value):
    # Only full settings carry the brand default. Leave patches and project overrides alone.
    if "projectSettingsOverrides" in value and value.get("branchNamePrefix") == "not3":
        value["branchNamePrefix"] = "t3"
    if "projectSettingsOverrides" in value and value.get("branchNamingMode") == "prefixedSemantic":
        value["branchNamingMode"] = "static"


def without_fork_settings(value):
    """`value` with every fork settings path removed, wherever a settings object holds one."""
    if isinstance(value, list):
        return [without_fork_settings(item) for item in value]
    if not isinstance(value, dict):
        return value
    value = {key: without_fork_settings(item) for key, item in value.items()}
    _normalize_branch_default(value)
    for path in SETTINGS_PATHS:
        parent = value
        for key in path[:-1]:
            parent = parent.get(key) if isinstance(parent, dict) else None
        if isinstance(parent, dict):
            parent.pop(path[-1], None)
    return value


def without_fork_divergences(value):
    """`value` without the replies the fork changes on purpose: discovery's Jujutsu row reports
    `implemented` (true in the fork, behind its `enableJujutsu` setting; false in the reference)."""
    if isinstance(value, list):
        return [without_fork_divergences(item) for item in value]
    if not isinstance(value, dict):
        return value
    value = {key: without_fork_divergences(item) for key, item in value.items()}
    _normalize_branch_default(value)
    if value.get("kind") == "jj" and "installHint" in value:
        value.pop("implemented", None)
    return value


def same_json(original, rust):
    """Whether two JSON texts (str or bytes) match once Ferrum's fork settings are removed. Texts
    that name no fork setting must match byte for byte."""
    if original == rust:
        return True
    text = rust.decode("utf-8", "replace") if isinstance(rust, bytes) else rust
    if not any(f'"{path[-1]}"' in text for path in SETTINGS_PATHS):
        return False
    try:
        left, right = json.loads(original), json.loads(rust)
    except ValueError:
        return False
    return _line(left) == _line(without_fork_settings(right))


def check(contracts=ROOT / "contracts"):
    """Whether removing the additions from the committed settings schema and applying them
    again gives the committed file."""
    committed = (Path(contracts) / "settings.json").read_text(encoding="utf-8")
    schema = SettingsSchema(committed)
    for entry in ADDITIONS["settings"]:
        schema.remove(tuple(entry["path"]))
    upstream = SettingsSchema(schema.text())
    for entry in ADDITIONS["settings"]:
        upstream.add(tuple(entry["path"]), entry["like"])
    return schema.text() != committed and upstream.text() == committed


if __name__ == "__main__":
    if sys.argv[1:] != ["--check"]:
        raise SystemExit("usage: fork_additions.py --check")
    if not check():
        raise SystemExit("contracts/settings.json does not hold exactly the fork additions")
    print("contracts/settings.json holds the fork additions")
