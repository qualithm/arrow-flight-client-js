#!/usr/bin/env bun
/**
 * Cross-runtime validation script.
 *
 * Packs the build with `npm pack`, installs the tarball into a temporary
 * project with every runtime dependency pinned to its bun.lock version, and
 * imports `@qualithm/arrow-flight-client` and its `./testing` subpath by name
 * in Bun, Node.js and Deno. Deno resolves only from that project's
 * node_modules, never from the registry.
 *
 * Then installs the tarball with npm, as a consumer would, next to the newest
 * release each peer range allows, and repeats the check in Node.js.
 *
 * Also checks that the package refuses to load under the conditions browser and
 * Worker bundlers resolve with, and that its types stand on its own dependencies.
 *
 * Run after `bun run build` with: bun run scripts/validate-runtime.ts
 */

import { spawn } from "node:child_process"
import { copyFile, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises"
import { tmpdir } from "node:os"
import { join } from "node:path"

// ── Package and lockfile ──────────────────────────────────────────────

type PackageJson = {
  name: string
  dependencies?: Record<string, string>
  peerDependencies?: Record<string, string>
}

type LockEntry = [string, string, { dependencies?: Record<string, string> }?, ...unknown[]]

type BunLock = { packages: Record<string, LockEntry> }

/** Splits a bun.lock `name@version` identifier. */
function parseIdent(ident: string): { name: string; version: string } {
  const at = ident.lastIndexOf("@")
  return { name: ident.slice(0, at), version: ident.slice(at + 1) }
}

/**
 * Collects the hoisted bun.lock version of every package the published
 * runtime dependencies pull in, so the temporary install can pin them all.
 */
function lockedRuntimeClosure(pkg: PackageJson, lock: BunLock): Map<string, string> {
  const roots = [...Object.keys(pkg.dependencies ?? {}), ...Object.keys(pkg.peerDependencies ?? {})]
  const pinned = new Map<string, string>()
  const queue = [...roots]
  for (let name = queue.shift(); name !== undefined; name = queue.shift()) {
    if (pinned.has(name)) {
      continue
    }
    const entry = lock.packages[name] as LockEntry | undefined
    if (entry === undefined) {
      throw new Error(`bun.lock has no hoisted entry for ${name}`)
    }
    pinned.set(name, parseIdent(entry[0]).version)
    queue.push(...Object.keys(entry[2]?.dependencies ?? {}))
  }
  return pinned
}

/**
 * Lists the deno.json `npm:` imports that are versionless or pin a version
 * other than bun.lock's.
 */
function denoImportDrift(imports: Record<string, string>, pinned: Map<string, string>): string[] {
  const drift: string[] = []
  for (const [key, target] of Object.entries(imports)) {
    if (!target.startsWith("npm:")) {
      continue
    }
    const match = /^npm:((?:@[^/@]+\/)?[^/@]+)(?:@([^/]+))?/.exec(target)
    const name = match?.[1] ?? ""
    const version = match?.[2]
    const locked = pinned.get(name)
    if (version === undefined || version !== locked) {
      drift.push(`${key}: ${target} (bun.lock pins ${name}@${locked ?? "nothing"})`)
    }
  }
  return drift
}

// ── Test Code ─────────────────────────────────────────────────────────

function getTestCode(packageName: string, expected: Record<string, string>): string {
  return `
import { existsSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import {
  createFlightClient,
  createFlightSqlClient,
  FlightClient,
  FlightSqlClient,
  FlightError,
  FlightConnectionError,
  FlightAuthError,
  FlightServerError,
  FlightTimeoutError,
  FlightCancelledError,
  DEFAULT_TIMEOUT_MS,
  encodeTableToFlightData,
  decodeFlightDataToTable,
} from "${packageName}";
import {
  createTestTable,
  createIntegerTable,
  tableToFlightData,
  collectFlightData,
  asyncIterable,
  cmdDescriptor,
  FlightDataSchema,
} from "${packageName}/testing";

const expected = ${JSON.stringify(expected)};

// Verify exports exist
const checks = [
  ["createFlightClient", typeof createFlightClient === "function"],
  ["createFlightSqlClient", typeof createFlightSqlClient === "function"],
  ["FlightClient", typeof FlightClient === "function"],
  ["FlightSqlClient", typeof FlightSqlClient === "function"],
  ["FlightError", typeof FlightError === "function"],
  ["FlightConnectionError", typeof FlightConnectionError === "function"],
  ["FlightAuthError", typeof FlightAuthError === "function"],
  ["FlightServerError", typeof FlightServerError === "function"],
  ["FlightTimeoutError", typeof FlightTimeoutError === "function"],
  ["FlightCancelledError", typeof FlightCancelledError === "function"],
  ["DEFAULT_TIMEOUT_MS", typeof DEFAULT_TIMEOUT_MS === "number"],
  ["encodeTableToFlightData", typeof encodeTableToFlightData === "function"],
  ["decodeFlightDataToTable", typeof decodeFlightDataToTable === "function"],
  ["testing/createTestTable", typeof createTestTable === "function"],
  ["testing/createIntegerTable", typeof createIntegerTable === "function"],
  ["testing/tableToFlightData", typeof tableToFlightData === "function"],
  ["testing/collectFlightData", typeof collectFlightData === "function"],
  ["testing/asyncIterable", typeof asyncIterable === "function"],
  ["testing/cmdDescriptor", typeof cmdDescriptor === "function"],
  ["testing/FlightDataSchema", typeof FlightDataSchema === "object" && FlightDataSchema !== null],
];

let passed = 0;
let failed = 0;

for (const [name, ok] of checks) {
  if (ok) {
    passed++;
  } else {
    failed++;
    console.error(\`FAIL: \${name} not exported correctly\`);
  }
}

// Report the version each dependency resolves to, and require the lockfile's
function resolvedVersion(name) {
  let dir = dirname(fileURLToPath(import.meta.resolve(name)));
  for (;;) {
    const manifest = join(dir, "package.json");
    if (existsSync(manifest)) {
      const pkg = JSON.parse(readFileSync(manifest, "utf8"));
      if (pkg.name === name) return pkg.version;
    }
    const parent = dirname(dir);
    if (parent === dir) return undefined;
    dir = parent;
  }
}

for (const [name, version] of Object.entries(expected)) {
  const actual = resolvedVersion(name);
  if (actual === version) {
    passed++;
    console.log(\`resolved \${name}@\${actual}\`);
  } else {
    failed++;
    console.error(\`FAIL: \${name} resolved to \${actual}, expected \${version}\`);
  }
}

// Test client creation (without connecting)
try {
  const client = createFlightClient({ url: "http://localhost:50051" });
  client.close();
  passed++;
} catch (error) {
  failed++;
  console.error("FAIL: createFlightClient threw:", error);
}

try {
  const client = createFlightSqlClient({ url: "http://localhost:50051" });
  client.close();
  passed++;
} catch (error) {
  failed++;
  console.error("FAIL: createFlightSqlClient threw:", error);
}

// Test error type guards
try {
  const error = new FlightError("test error");
  if (!FlightError.isError(error)) {
    throw new Error("FlightError.isError failed");
  }
  passed++;
} catch (error) {
  failed++;
  console.error("FAIL: FlightError.isError threw:", error);
}

// Round-trip a testing helper table through the IPC encoder
try {
  const table = createIntegerTable(3);
  const decoded = await decodeFlightDataToTable(encodeTableToFlightData(table));
  if (decoded.numRows !== 3) {
    throw new Error(\`expected 3 rows, got \${decoded.numRows}\`);
  }
  passed++;
} catch (error) {
  failed++;
  console.error("FAIL: IPC round trip threw:", error);
}

console.log(\`Passed: \${passed}, Failed: \${failed}\`);
process.exit(failed > 0 ? 1 : 0);
`.trim()
}

/** Imports every entry point's values by name, and reports the error loading them throws. */
function getRefusalCode(packageName: string, names: Record<string, string[]>): string {
  return Object.entries(names)
    .map(([specifier, exported], index) => {
      const imports = exported.map((name) => `${name} as ${name}${String(index)}`).join(", ")
      const uses = exported.map((name) => `${name}${String(index)}`).join(", ")
      return `import { ${imports} } from "${packageName}${specifier.slice(1)}"\nconsole.log(${uses})`
    })
    .join("\n")
}

// ── Runtime Detection ─────────────────────────────────────────────────

type RuntimeInfo = {
  name: string
  command: string
  args: string[]
  available: boolean
  version?: string
}

async function checkRuntime(
  name: string,
  command: string,
  versionArg: string
): Promise<RuntimeInfo> {
  return new Promise((resolve) => {
    const proc = spawn(command, [versionArg], { stdio: ["ignore", "pipe", "ignore"] })
    let version = ""

    proc.stdout.on("data", (data: Buffer) => {
      version += data.toString()
    })

    proc.on("error", () => {
      resolve({ name, command, args: [], available: false })
    })

    proc.on("close", (code) => {
      resolve({
        name,
        command,
        args: [],
        available: code === 0,
        version: version.trim().split("\n")[0]
      })
    })
  })
}

// ── Process helpers ───────────────────────────────────────────────────

async function run(
  command: string,
  args: string[],
  cwd: string
): Promise<{ success: boolean; output: string; stdout: string }> {
  return new Promise((resolve) => {
    const proc = spawn(command, args, { cwd, stdio: ["ignore", "pipe", "pipe"] })
    let output = ""
    let stdout = ""

    proc.stdout.on("data", (data: Buffer) => {
      output += data.toString()
      stdout += data.toString()
    })
    proc.stderr.on("data", (data: Buffer) => {
      output += data.toString()
    })

    proc.on("error", (error) => {
      resolve({ success: false, output: error.message, stdout })
    })

    proc.on("close", (code) => {
      resolve({ success: code === 0, output: output.trim(), stdout })
    })
  })
}

async function runChecked(command: string, args: string[], cwd: string): Promise<string> {
  const result = await run(command, args, cwd)
  if (!result.success) {
    throw new Error(`${command} ${args.join(" ")} failed:\n${result.output}`)
  }
  return result.stdout
}

// ── Setup ─────────────────────────────────────────────────────────────

/** The packed build, and the pinned version of each of its direct runtime dependencies. */
type PackedBuild = { packageName: string; tarball: string; expected: Record<string, string> }

/**
 * Packs the build and installs the tarball into `projectDir`, pinning every
 * runtime dependency to its bun.lock version.
 *
 * @returns the packed build
 */
async function installPackedBuild(
  root: string,
  tmpDir: string,
  projectDir: string
): Promise<PackedBuild> {
  const pkg = JSON.parse(await readFile(join(root, "package.json"), "utf8")) as PackageJson
  const lock = Bun.JSONC.parse(await readFile(join(root, "bun.lock"), "utf8")) as BunLock
  const pinned = lockedRuntimeClosure(pkg, lock)

  const deno = Bun.JSONC.parse(await readFile(join(root, "deno.json"), "utf8")) as {
    imports?: Record<string, string>
  }
  const drift = denoImportDrift(deno.imports ?? {}, pinned)
  if (drift.length > 0) {
    throw new Error(`deno.json imports do not match bun.lock:\n  ${drift.join("\n  ")}`)
  }

  const packed = JSON.parse(
    await runChecked(
      "npm",
      ["pack", "--ignore-scripts", "--json", "--pack-destination", tmpDir],
      root
    )
  ) as { filename: string }[]
  const tarball = join(tmpDir, packed[0].filename)

  const peers = Object.fromEntries(
    Object.keys(pkg.peerDependencies ?? {}).map((name) => [name, pinned.get(name) ?? ""])
  )
  await mkdir(projectDir)
  await writeFile(
    join(projectDir, "package.json"),
    JSON.stringify(
      {
        name: "validate-runtime",
        private: true,
        type: "module",
        dependencies: { [pkg.name]: `file:${tarball}`, ...peers },
        overrides: Object.fromEntries(pinned)
      },
      null,
      2
    )
  )
  // Carries the repo's release-age quarantine into the temporary install
  await copyFile(join(root, "bunfig.toml"), join(projectDir, "bunfig.toml"))
  await runChecked("bun", ["install", "--linker", "hoisted", "--ignore-scripts"], projectDir)

  // A types package has no entry point to resolve
  const direct = [...Object.keys(pkg.dependencies ?? {}), ...Object.keys(peers)].filter(
    (name) => !name.startsWith("@types/")
  )
  const expected = Object.fromEntries(direct.map((name) => [name, pinned.get(name) ?? ""]))
  return { packageName: pkg.name, tarball, expected }
}

/**
 * Installs the tarball into `projectDir` with npm, next to the newest release
 * each peer range allows. npm refuses the install if a range excludes it.
 *
 * @returns the installed version of each peer dependency
 */
async function installWithNewestPeers(
  root: string,
  tarball: string,
  projectDir: string
): Promise<Record<string, string>> {
  const pkg = JSON.parse(await readFile(join(root, "package.json"), "utf8")) as PackageJson
  const peers: Record<string, string> = {}
  for (const [name, range] of Object.entries(pkg.peerDependencies ?? {})) {
    const major = /\d+/.exec(range)?.[0] ?? "latest"
    const output = await runChecked("npm", ["view", `${name}@${major}`, "version", "--json"], root)
    const versions = JSON.parse(output) as string | string[]
    peers[name] = Array.isArray(versions) ? (versions.at(-1) ?? "") : versions
  }

  await mkdir(projectDir)
  await writeFile(
    join(projectDir, "package.json"),
    JSON.stringify({ name: "validate-newest-peers", private: true, type: "module" })
  )
  await runChecked(
    "npm",
    [
      "install",
      "--ignore-scripts",
      "--no-audit",
      "--no-fund",
      tarball,
      ...Object.entries(peers).map(([name, version]) => `${name}@${version}`)
    ],
    projectDir
  )
  return peers
}

/** The conditions a browser or Worker bundler resolves with. */
const REFUSED_CONDITIONS = ["browser", "workerd", "worker"]

/**
 * Checks that each of the package's entry points throws the error naming the
 * supported runtimes, imported under each refused condition by Node.js and in a
 * browser bundle.
 *
 * @returns what did not throw it
 */
async function checkRefusal(packageName: string, projectDir: string): Promise<string[]> {
  const problems: string[] = []
  const listing = join(projectDir, "exports.mjs")
  await writeFile(
    listing,
    `const names = async (from) => Object.keys(await import(from)).sort()
console.log(JSON.stringify({ ".": await names("${packageName}"), "./testing": await names("${packageName}/testing") }))
`
  )
  const names = JSON.parse(await runChecked("node", [listing], projectDir)) as Record<
    string,
    string[]
  >

  for (const [entry, exported] of Object.entries(names)) {
    const file = join(projectDir, `refused${entry === "." ? "" : "-testing"}.mjs`)
    await writeFile(file, getRefusalCode(packageName, { [entry]: exported }))
    const expectRefusal = async (how: string, args: string[]): Promise<void> => {
      const { success, output } = await run("node", args, projectDir)
      if (success || !/FlightError: .*browser or Worker.*Node\.js, Bun or Deno/.test(output)) {
        problems.push(`${entry} ${how}: ${output.slice(0, 500)}`)
      }
    }
    for (const condition of REFUSED_CONDITIONS) {
      await expectRefusal(`under ${condition}`, [`--conditions=${condition}`, file])
    }

    const outdir = join(projectDir, "browser-bundle")
    const { outputs } = await Bun.build({ entrypoints: [file], outdir, target: "browser" })
    const bundle = await readFile(outputs[0].path, "utf8")
    if (/["']node:/.test(bundle)) {
      problems.push(`${entry} bundled for a browser still imports a node: module`)
    }
    await expectRefusal("bundled for a browser", [outputs[0].path])
  }
  return problems
}

/**
 * Type-checks an import of each entry point where the package sees only the
 * dependencies it declares, in a project with no `types` of its own.
 *
 * @returns the errors in the package's declarations or the import itself
 */
async function checkTypes(
  root: string,
  { packageName, tarball, expected }: PackedBuild,
  projectDir: string
): Promise<string[]> {
  const pkg = JSON.parse(await readFile(join(root, "package.json"), "utf8")) as PackageJson
  const peers = Object.fromEntries(
    Object.keys(pkg.peerDependencies ?? {}).map((name) => [name, expected[name]])
  )
  await mkdir(projectDir)
  await writeFile(
    join(projectDir, "package.json"),
    JSON.stringify({
      name: "validate-types",
      private: true,
      type: "module",
      dependencies: { [packageName]: `file:${tarball}`, ...peers }
    })
  )
  await copyFile(join(root, "bunfig.toml"), join(projectDir, "bunfig.toml"))
  await runChecked("bun", ["install", "--linker", "isolated", "--ignore-scripts"], projectDir)
  // Bun's fallback folder, where a package would find what it forgot to declare
  await rm(join(projectDir, "node_modules", ".bun", "node_modules"), { recursive: true })
  await writeFile(
    join(projectDir, "types.mts"),
    `import * as client from "${packageName}"
import * as testing from "${packageName}/testing"
void [client, testing]
`
  )
  await writeFile(
    join(projectDir, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        lib: ["es2023"],
        module: "nodenext",
        noEmit: true,
        strict: true,
        target: "es2023",
        types: []
      },
      files: ["types.mts"]
    })
  )
  const tsc = join(root, "node_modules", "typescript", "bin", "tsc")
  const { output } = await run("node", [tsc, "--pretty", "false"], projectDir)
  // An error inside a dependency's own types is not this package's
  return output
    .split("\n")
    .filter((line) => line.startsWith("types.mts") || line.includes(`${packageName}/`))
}

// ── Main ──────────────────────────────────────────────────────────────

async function main(): Promise<void> {
  console.log("Cross-Runtime Validation")
  console.log("========================\n")

  // Check available runtimes
  const runtimes: RuntimeInfo[] = await Promise.all([
    checkRuntime("Bun", "bun", "--version").then((r) => ({ ...r, args: ["run"] })),
    checkRuntime("Node.js", "node", "--version"),
    checkRuntime("Deno", "deno", "--version").then((r) => ({
      ...r,
      args: ["run", "--allow-read", "--allow-env", "--node-modules-dir=manual", "--cached-only"]
    }))
  ])

  console.log("Available runtimes:")
  for (const runtime of runtimes) {
    const status = runtime.available ? `✓ ${runtime.version ?? "unknown"}` : "✗ not found"
    console.log(`  ${runtime.name}: ${status}`)
  }
  console.log()

  const available = runtimes.filter((r) => r.available)
  if (available.length === 0) {
    console.error("No runtimes available for testing")
    process.exitCode = 1
    return
  }

  const tmpDir = await mkdtemp(join(tmpdir(), "arrow-flight-test-"))

  try {
    const projectDir = join(tmpDir, "project")
    const packed = await installPackedBuild(process.cwd(), tmpDir, projectDir)
    const { packageName, tarball, expected } = packed
    console.log(`Installed the packed ${packageName} with bun.lock versions:`)
    for (const [name, version] of Object.entries(expected)) {
      console.log(`  ${name}@${version}`)
    }
    console.log()

    const testFile = join(projectDir, "test.mjs")
    await writeFile(testFile, getTestCode(packageName, expected))

    console.log("Running validation tests:")
    console.log("-".repeat(40))

    let passed = 0
    let failed = 0

    for (const runtime of available) {
      const result = await run(runtime.command, [...runtime.args, testFile], projectDir)

      if (result.success) {
        console.log(`${runtime.name}: ✓ PASS`)
        passed++
      } else {
        console.log(`${runtime.name}: ✗ FAIL`)
        failed++
      }
      console.log(`  ${result.output.split("\n").join("\n  ")}`)
    }

    for (const [name, check] of [
      ["Browser and Worker refusal", async () => checkRefusal(packageName, projectDir)],
      [
        "Types without undeclared dependencies",
        async () => checkTypes(process.cwd(), packed, join(tmpDir, "types"))
      ]
    ] as const) {
      const problems = await check()
      console.log(`${name}: ${problems.length === 0 ? "✓ PASS" : "✗ FAIL"}`)
      if (problems.length === 0) {
        passed++
      } else {
        failed++
        console.log(`  ${problems.join("\n  ")}`)
      }
    }

    const peersDir = join(tmpDir, "newest-peers")
    const peers = await installWithNewestPeers(process.cwd(), tarball, peersDir)
    const peersTest = join(peersDir, "test.mjs")
    await writeFile(peersTest, getTestCode(packageName, peers))
    const result = await run("node", [peersTest], peersDir)
    console.log(`npm install with the newest peers: ${result.success ? "✓ PASS" : "✗ FAIL"}`)
    console.log(`  ${result.output.split("\n").join("\n  ")}`)
    if (result.success) {
      passed++
    } else {
      failed++
    }

    console.log("-".repeat(40))
    console.log()
    console.log(`Results: ${String(passed)} passed, ${String(failed)} failed`)
    console.log()

    if (failed > 0) {
      process.exitCode = 1
    }
  } finally {
    await rm(tmpDir, { recursive: true, force: true })
  }
}

main().catch((error: unknown) => {
  console.error("Validation failed:", error)
  process.exitCode = 1
})
