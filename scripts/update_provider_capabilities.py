#!/usr/bin/env python3
"""Regenerates src/provider_capabilities.json from the pinned reference.

Import the same capability constants as the reference drivers, including
both OpenCode generations and the generic ACP registry adapter.

Usage: scripts/update_provider_capabilities.py <reference checkout> [--check]
"""
import json
import pathlib
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUTPUT = ROOT / "src/provider_capabilities.json"
SERVER = "apps/server/src"
CONSTANTS = {
    "acpRegistry": ("AcpProviderCapabilities", "packages/provider-acp/src/server/capabilities.ts"),
    "antigravity": ("AntigravityProviderCapabilities", f"{SERVER}/provider/acp/AntigravityConfig.ts"),
    "claudeAgent": ("ClaudeProviderCapabilities", f"{SERVER}/orchestration-v2/Adapters/ClaudeAdapterSupport.ts"),
    "codex": ("CodexProviderCapabilities", f"{SERVER}/orchestration-v2/Adapters/CodexAdapterSupport.ts"),
    "cursor": ("CursorProviderCapabilities", "packages/provider-cursor/src/server/capabilities.ts"),
    "fx": ("FxProviderCapabilities", "packages/provider-fx/src/server/constants.ts"),
    "githubCopilot": ("CopilotProviderCapabilities", "packages/provider-copilot/src/server/capabilities.ts"),
    "kiro": ("KiroProviderCapabilities", "packages/provider-kiro/src/server/constants.ts"),
    "muse": ("MuseProviderCapabilities", "packages/provider-muse/src/server/capabilities.ts"),
    "opencode": ("OpenCodeProviderCapabilities", "packages/provider-opencode/src/server/capabilities.ts"),
    "opencode2": ("OpenCode2ProviderCapabilities", "packages/provider-opencode/src/server/capabilities.ts"),
    "pi": ("PiProviderCapabilities", "packages/provider-pi/src/server/capabilities.ts"),
}


def capabilities(checkout: pathlib.Path) -> dict:
    out = {}
    for driver, (name, module) in CONSTANTS.items():
        url = json.dumps((checkout / module).resolve().as_uri())
        out[driver] = json.loads(subprocess.run(
            ["node", "--input-type=module", "-e",
             f"const {{ {name} }} = await import({url});process.stdout.write(JSON.stringify({name}))"],
            check=True, stdout=subprocess.PIPE, text=True, cwd=checkout).stdout)
    # This adapter starts a dedicated CLI per turn. It cannot keep live
    # background tasks or steer a running turn, and exposes no plan deltas.
    copilot = out["githubCopilot"]
    for section, features in {
        "turns": ("supportsActiveSteering", "activeSteeringInterruptsTools", "activeSteeringAcceptsAttachments"),
        "streaming": ("streamsToolOutput", "streamsPlanText"),
        "tools": ("supportsBackgroundWait",),
        "planning": ("emitsPlanUpdated", "emitsTodoList", "emitsProposedPlan", "planDeltasHaveItemIds"),
        "subagents": ("supportsSubagents", "emitsSubagentLifecycle", "canWaitForSubagents", "canCloseSubagents"),
        "context": ("canGenerateSummaries",),
        "threads": ("canCreateEmptyThread", "canReadThreadSnapshot"),
        "checkpointing": ("providerCanReadConversationSnapshot", "providerRollbackReturnsSnapshot"),
    }.items():
        for feature in features:
            assert feature in copilot[section], feature
            copilot[section][feature] = False
    return out


def main() -> None:
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    text = json.dumps(capabilities(pathlib.Path(sys.argv[1])), indent=2, sort_keys=True) + "\n"
    if "--check" in sys.argv[2:]:
        if OUTPUT.read_text() != text:
            sys.exit(f"{OUTPUT.relative_to(ROOT)} is not the pinned reference's; run {pathlib.Path(__file__).name}")
        return
    OUTPUT.write_text(text)


if __name__ == "__main__":
    main()
