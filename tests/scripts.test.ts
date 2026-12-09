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
