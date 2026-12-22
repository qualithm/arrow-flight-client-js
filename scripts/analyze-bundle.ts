#!/usr/bin/env bun
/**
 * Bundle size check.
 *
 * Bundles what an application importing part of the built package ships, with
 * every dependency, and reports its minified and gzipped size and the bytes each
 * package adds. Fails when a bundle is over its budget in `bundle-budget.json`,
 * or holds a module its import should leave out.
 *
 * Run after `bun run build` with: bun run scripts/analyze-bundle.ts
 * Pass `--update` to write the current sizes as the new budget.
 */

import { existsSync } from "node:fs"
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { gzipSync } from "node:zlib"

const root = join(import.meta.dir, "..")
const budgetPath = join(root, "bundle-budget.json")

/** How far over its budget a bundle may grow, so a dependency's patch release passes. */
const TOLERANCE = 0.02

type Scenario = {
  /** The built module an application imports from. */
  from: string
  /** What it imports. */
  imports: string
  /** Bundle inputs that show tree-shaking broke. */
  forbidden: RegExp[]
}

const SCENARIOS: Record<string, Scenario> = {
  everything: { from: "dist/index.js", imports: "*", forbidden: [] },
  "FlightClient only": {
    from: "dist/index.js",
    imports: "{ FlightClient }",
    forbidden: [/FlightSql_pb/, /node_modules\/apache-arrow\//]
  },
  "IPC only": {
    from: "dist/index.js",
    imports: "{ decodeFlightDataStream, encodeRecordBatchesToFlightData }",
    forbidden: [/node_modules\/@connectrpc\/connect-node\//]
  },
  testing: { from: "dist/testing/index.js", imports: "*", forbidden: [] }
}

type Size = { minified: number; gzip: number }
type Bundle = Size & {
  /** Minified bytes by package, or by file for this package's own. */
  parts: [name: string, bytes: number][]
  /** Inputs that match the scenario's `forbidden`. */
  leaked: string[]
}

/** The package an input belongs to, or its path under `dist` for this package's own. */
function owner(input: string): string {
  const inPackage = /.*node_modules\/((?:@[^/]+\/)?[^/]+)\//.exec(input)?.[1]
  return inPackage ?? input.replace(/^.*\bdist\//, "dist/")
}

async function bundle({ from, imports, forbidden }: Scenario, dir: string): Promise<Bundle> {
  const target = join(root, from)
  if (!existsSync(target)) {
    throw new Error(`${from} does not exist. Run \`bun run build\` first`)
  }
  const entry = join(dir, "entry.js")
  await writeFile(entry, `export ${imports} from ${JSON.stringify(target)}\n`)

  const { outputs, metafile } = await Bun.build({
    entrypoints: [entry],
    metafile: true,
    minify: true,
    target: "node"
  })
  const output = Object.values(metafile?.outputs ?? {}).at(0)
  if (outputs.length !== 1 || output === undefined) {
    throw new Error(`expected one bundle with a metafile, got ${String(outputs.length)}`)
  }

  const parts = new Map<string, number>()
  const leaked: string[] = []
  for (const [input, { bytesInOutput }] of Object.entries(output.inputs)) {
    if (bytesInOutput === 0 || input.endsWith("entry.js")) {
      continue
    }
    parts.set(owner(input), (parts.get(owner(input)) ?? 0) + bytesInOutput)
    if (forbidden.some((pattern) => pattern.test(input))) {
      leaked.push(input)
    }
  }
  const code = new Uint8Array(await outputs[0].arrayBuffer())
  return {
    minified: code.length,
    gzip: gzipSync(code, { level: 9 }).length,
    parts: [...parts].sort(([, a], [, b]) => b - a),
    leaked
  }
}

const kilobytes = (bytes: number): string => `${(bytes / 1024).toFixed(1)} KB`

function report(name: string, { minified, gzip, parts }: Bundle): void {
  console.log(`${name}: ${kilobytes(minified)} minified, ${kilobytes(gzip)} gzip`)
  for (const [part, bytes] of parts.slice(0, 8)) {
    console.log(`  ${part.padEnd(36)}${kilobytes(bytes).padStart(10)}`)
  }
  console.log()
}

/** Why a bundle fails: what it should not hold, and each size over budget. */
function problems(name: string, bundle: Bundle, budget: Partial<Record<string, Size>>): string[] {
  const found = bundle.leaked.map((input) => `${name}: holds ${owner(input)} (${input})`)
  const limit = budget[name]
  if (limit === undefined) {
    return [...found, `${name}: has no budget in bundle-budget.json`]
  }
  for (const measure of ["minified", "gzip"] as const) {
    if (bundle[measure] > limit[measure] * (1 + TOLERANCE)) {
      found.push(
        `${name}: ${String(bundle[measure])} bytes ${measure}, over its budget of ${String(limit[measure])}`
      )
    }
  }
  return found
}

async function main(): Promise<void> {
  const update = process.argv.includes("--update")
  const budget = update
    ? {}
    : (JSON.parse(await readFile(budgetPath, "utf8")) as Partial<Record<string, Size>>)

  // Inside the repo, so the entry resolves the same dependencies the build does
  const parent = join(root, "node_modules", ".tmp")
  await mkdir(parent, { recursive: true })
  const dir = await mkdtemp(join(parent, "bundle-"))
  const sizes: Record<string, Size> = {}
  const failures: string[] = []
  try {
    for (const [name, scenario] of Object.entries(SCENARIOS)) {
      const result = await bundle(scenario, dir)
      report(name, result)
      sizes[name] = { minified: result.minified, gzip: result.gzip }
      failures.push(...problems(name, result, update ? sizes : budget))
    }
  } finally {
    await rm(dir, { recursive: true, force: true })
  }

  if (failures.length > 0) {
    console.error(`Bundle check failed:\n  ${failures.join("\n  ")}`)
    process.exitCode = 1
    return
  }
  if (update) {
    await writeFile(budgetPath, `${JSON.stringify(sizes, null, 2)}\n`)
    console.log("Wrote bundle-budget.json")
  }
}

main().catch((error: unknown) => {
  console.error("Bundle check failed:", error instanceof Error ? error.message : error)
  process.exitCode = 1
})
