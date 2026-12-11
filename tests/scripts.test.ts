import { afterEach, describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

const REPO_ROOT = path.resolve(import.meta.dir, "..");
const INSTALL_SCRIPT = path.join(REPO_ROOT, "scripts", "install-launchagent.sh");
const ADD_TARGET_SCRIPT = path.join(REPO_ROOT, "scripts", "add-target.sh");

const tempDirs: string[] = [];
function makeTempDir(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "t3-relay-scripts-test-"));
  tempDirs.push(dir);
  return dir;
}

/**
 * Runs add-target.sh against a temp routes.json with a stub `security` on PATH (so the real
 * Keychain is never touched) and a temp HOME (so no real LaunchAgents are inspected).
 */
function runAddTarget(dir: string, args: string[], secret = "s3cr3t-value") {
  const bin = path.join(dir, "bin");
  const home = path.join(dir, "home");
  fs.mkdirSync(bin, { recursive: true });
  fs.mkdirSync(home, { recursive: true });
  const stub = path.join(bin, "security");
  if (!fs.existsSync(stub)) {
    fs.writeFileSync(
      stub,
      `#!/bin/sh\nif [ "$1" = "-i" ]; then cat > "${path.join(dir, "security-stdin.log")}"; fi\nexit 0\n`,
      { mode: 0o755 },
    );
  }
  const routesFile = path.join(dir, "routes.json");
  const res = spawnSync("bash", [ADD_TARGET_SCRIPT, ...args], {
    encoding: "utf8",
    env: {
      ...process.env,
      PATH: `${bin}:${process.env.PATH ?? ""}`,
      HOME: home,
      ROUTES_FILE: routesFile,
      T3_RELAY_LABEL: "com.example.t3-relay",
    },
    input: `${secret}\n`,
  });
  return { res, routesFile };
}

function readTarget(routesFile: string, name: string): Record<string, unknown> {
  const data = JSON.parse(fs.readFileSync(routesFile, "utf8"));
  return data.targets.find((t: { name: string }) => t.name === name);
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("shell scripts", () => {
  it("pass bash -n syntax validation", () => {
    for (const script of [INSTALL_SCRIPT, ADD_TARGET_SCRIPT]) {
      const res = spawnSync("bash", ["-n", script], { encoding: "utf8" });
      expect(res.status).toBe(0);
    }
  });

  it("add-target.sh rejects an unknown --adapter before touching the Keychain", () => {
    const dir = makeTempDir();
    for (const args of [
      ["--adapter", "slack", "n", "https://x.example", "svc"],
      ["--adapter=bogus", "n", "https://x.example", "svc"],
      ["--nope", "n", "https://x.example", "svc"],
      ["--adapter", "claude-routine", "n", "https://x.example"],
    ]) {
      const res = spawnSync("bash", [ADD_TARGET_SCRIPT, ...args], {
        encoding: "utf8",
        env: { ...process.env, ROUTES_FILE: path.join(dir, "routes.json") },
        input: "",
      });
      expect(res.status).toBe(64);
    }
    expect(fs.existsSync(path.join(dir, "routes.json"))).toBe(false);
  });

  it("add-target.sh rejects bad --filter / --enrich combinations before touching the Keychain", () => {
    const dir = makeTempDir();
    for (const args of [
      ["--filter", "bogus", "n", "https://x.example", "svc"],
      ["--filter=bogus", "n", "https://x.example", "svc"],
      ["--filter=", "n", "https://x.example", "svc"],
      ["--adapter", "claude-routine", "--enrich", "n", "https://x.example", "svc"],
      ["--enrich", "--adapter=claude-routine", "n", "https://x.example", "svc"],
      ["--enrich", "--no-enrich", "n", "https://x.example", "svc"],
    ]) {
      const { res } = runAddTarget(dir, args);
      expect(res.status).toBe(64);
    }
    expect(fs.existsSync(path.join(dir, "routes.json"))).toBe(false);
    expect(fs.existsSync(path.join(dir, "security-stdin.log"))).toBe(false);
  });

  it("add-target.sh --adapter claude-routine --filter workflow writes a valid routine target", async () => {
    const dir = makeTempDir();
    const { res, routesFile } = runAddTarget(dir, [
      "--adapter",
      "claude-routine",
      "--filter",
      "workflow",
      "claude",
      "https://api.anthropic.com/v1/claude_code/routines/r1/fire",
      "t3-relay-claude",
    ]);
    expect(res.status).toBe(0);
    const raw = fs.readFileSync(routesFile, "utf8");
    expect(raw).toContain(`"adapter": "claude-routine"`);
    expect(raw).toContain(`"filter": "workflow"`);
    expect(raw).not.toContain("s3cr3t-value");
    expect(res.stdout).not.toContain("s3cr3t-value");
    expect(res.stderr).not.toContain("s3cr3t-value");
    const { parseRoutesFile } = await import("../src/routing.ts");
    const parsed = parseRoutesFile(JSON.parse(raw), routesFile);
    expect(parsed.targets[0]).toMatchObject({ adapter: "claude-routine", filter: "workflow" });
    expect(parsed.targets[0]?.enrich).toBeUndefined();
  });

  it("add-target.sh --enrich writes enrich: true on a webhook target", async () => {
    const dir = makeTempDir();
    const { res, routesFile } = runAddTarget(dir, ["--enrich", "board", "https://board.example/hook", "t3-relay-board"]);
    expect(res.status).toBe(0);
    const raw = fs.readFileSync(routesFile, "utf8");
    expect(raw).toContain(`"enrich": true`);
    expect(raw).not.toContain(`"adapter"`);
    expect(raw).not.toContain("s3cr3t-value");
    const { parseRoutesFile } = await import("../src/routing.ts");
    const parsed = parseRoutesFile(JSON.parse(raw), routesFile);
    expect(parsed.targets[0]).toMatchObject({ name: "board", enrich: true });
    // The secret reaches `security -i` on stdin only, hex-encoded.
    const keychainInput = fs.readFileSync(path.join(dir, "security-stdin.log"), "utf8");
    expect(keychainInput).toContain(`-X ${Buffer.from("s3cr3t-value").toString("hex")}`);
    expect(keychainInput).not.toContain("s3cr3t-value");
  });

  it("add-target.sh re-runs preserve filter/enrich unless overridden", () => {
    const dir = makeTempDir();
    const url = "https://board.example/hook";
    let r = runAddTarget(dir, ["--enrich", "--filter=workflow", "board", url, "t3-relay-board"]);
    expect(r.res.status).toBe(0);
    const routesFile = r.routesFile;
    expect(readTarget(routesFile, "board")).toEqual({
      name: "board",
      url,
      keychainService: "t3-relay-board",
      filter: "workflow",
      enrich: true,
    });

    // No flags: everything kept, file byte-identical.
    const before = fs.readFileSync(routesFile, "utf8");
    r = runAddTarget(dir, ["board", url, "t3-relay-board"]);
    expect(r.res.status).toBe(0);
    expect(fs.readFileSync(routesFile, "utf8")).toBe(before);

    // Override filter only: enrich kept.
    r = runAddTarget(dir, ["--filter", "none", "board", url, "t3-relay-board"]);
    expect(r.res.status).toBe(0);
    expect(readTarget(routesFile, "board")).toMatchObject({ filter: "none", enrich: true });

    // --no-enrich clears enrich, filter kept.
    r = runAddTarget(dir, ["--no-enrich", "board", url, "t3-relay-board"]);
    expect(r.res.status).toBe(0);
    const t = readTarget(routesFile, "board");
    expect(t.filter).toBe("none");
    expect("enrich" in t).toBe(false);

    // Routine target keeps its filter on a plain re-run.
    const fire = "https://api.anthropic.com/v1/claude_code/routines/r1/fire";
    r = runAddTarget(dir, ["--adapter", "claude-routine", "--filter", "workflow", "claude", fire, "t3-relay-claude"]);
    expect(r.res.status).toBe(0);
    r = runAddTarget(dir, ["--adapter", "claude-routine", "claude", fire, "t3-relay-claude"]);
    expect(r.res.status).toBe(0);
    expect(readTarget(routesFile, "claude")).toMatchObject({ adapter: "claude-routine", filter: "workflow" });
  });

  it("add-target.sh leaves a plain webhook target byte-identical to the pre-flag format", () => {
    const dir = makeTempDir();
    const { res, routesFile } = runAddTarget(dir, ["chief", "https://chief.example/hook", "t3-relay-chief"]);
    expect(res.status).toBe(0);
    expect(fs.readFileSync(routesFile, "utf8")).toBe(
      JSON.stringify(
        {
          targets: [{ name: "chief", url: "https://chief.example/hook", keychainService: "t3-relay-chief" }],
          routes: {},
          default: ["chief"],
        },
        null,
        2,
      ) + "\n",
    );
  });

  it("install-launchagent.sh generates a valid parameterized plist in --dry-run mode", () => {
    const dir = makeTempDir();
    const fakeHome = path.join(dir, "home");
    const launchAgents = path.join(fakeHome, "Library", "LaunchAgents");
    fs.mkdirSync(launchAgents, { recursive: true });

    const res = spawnSync("bash", [INSTALL_SCRIPT, "--dry-run", "com.example.t3-relay"], {
      encoding: "utf8",
      env: {
        ...process.env,
        HOME: fakeHome,
        LAUNCHAGENTS_DIR: launchAgents,
        T3_RELAY_LAUNCHCTL_LIST: "",
      },
    });
    expect(res.status).toBe(0);

    const plistPath = path.join(launchAgents, "com.example.t3-relay.plist");
    expect(fs.existsSync(plistPath)).toBe(true);
    const xml = fs.readFileSync(plistPath, "utf8");
    expect(xml).toContain("<string>com.example.t3-relay</string>");
    expect(xml).toContain(`<string>${REPO_ROOT}/src/index.ts</string>`);
    expect(xml).toContain(`<string>${fakeHome}</string>`);
    expect(xml).toContain(`<string>${fakeHome}/Library/Logs/t3-relay.log</string>`);
    const bunBin = spawnSync("which", ["bun"], { encoding: "utf8" }).stdout.trim();
    const xmlWithoutRepoOrBun = xml
      .replaceAll(REPO_ROOT, "<REPO_ROOT>")
      .replaceAll(path.dirname(bunBin), "<BUN_DIR>");
    expect(xmlWithoutRepoOrBun).not.toContain("/Users/");
  });

  it("install-launchagent.sh refuses to double-install when another t3-relay label is loaded", () => {
    const dir = makeTempDir();
    const fakeHome = path.join(dir, "home");
    const launchAgents = path.join(fakeHome, "Library", "LaunchAgents");
    fs.mkdirSync(launchAgents, { recursive: true });

    const res = spawnSync("bash", [INSTALL_SCRIPT, "--dry-run", "com.t3workflow.t3-relay"], {
      encoding: "utf8",
      env: {
        ...process.env,
        HOME: fakeHome,
        LAUNCHAGENTS_DIR: launchAgents,
        T3_RELAY_LAUNCHCTL_LIST: "com.apple.Finder\ncom.custom.t3-relay\n",
      },
    });
    expect(res.status).toBe(78);
    expect(res.stderr).toContain("Refusing to install 'com.t3workflow.t3-relay'");
    expect(res.stderr).toContain("com.custom.t3-relay (loaded)");
    expect(fs.existsSync(path.join(launchAgents, "com.t3workflow.t3-relay.plist"))).toBe(false);
  });

  it("install-launchagent.sh refuses to double-install when another t3-relay plist exists on disk", () => {
    const dir = makeTempDir();
    const fakeHome = path.join(dir, "home");
    const launchAgents = path.join(fakeHome, "Library", "LaunchAgents");
    fs.mkdirSync(launchAgents, { recursive: true });
    fs.writeFileSync(path.join(launchAgents, "com.existing.t3-relay.plist"), "<plist/>");

    const res = spawnSync("bash", [INSTALL_SCRIPT, "--dry-run", "com.t3workflow.t3-relay"], {
      encoding: "utf8",
      env: {
        ...process.env,
        HOME: fakeHome,
        LAUNCHAGENTS_DIR: launchAgents,
        T3_RELAY_LAUNCHCTL_LIST: "",
      },
    });
    expect(res.status).toBe(78);
    expect(res.stderr).toContain("com.existing.t3-relay");
  });

  it("install-launchagent.sh allows re-installing the same label cleanly", () => {
    const dir = makeTempDir();
    const fakeHome = path.join(dir, "home");
    const launchAgents = path.join(fakeHome, "Library", "LaunchAgents");
    fs.mkdirSync(launchAgents, { recursive: true });
    fs.writeFileSync(path.join(launchAgents, "com.custom.t3-relay.plist"), "<plist/>");

    const res = spawnSync("bash", [INSTALL_SCRIPT, "--dry-run", "com.custom.t3-relay"], {
      encoding: "utf8",
      env: {
        ...process.env,
        HOME: fakeHome,
        LAUNCHAGENTS_DIR: launchAgents,
        T3_RELAY_LAUNCHCTL_LIST: "com.custom.t3-relay\n",
      },
    });
    expect(res.status).toBe(0);
  });
});
