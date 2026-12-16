import { readFileSync } from "node:fs"

import { describe, expect, it } from "vitest"

type Manifest = {
  dependencies: Record<string, string>
  devDependencies: Record<string, string>
  peerDependencies: Record<string, string>
}

const manifest = JSON.parse(
  readFileSync(new URL("../../../package.json", import.meta.url), "utf8")
) as Manifest

const EXACT = /^\d+\.\d+\.\d+/

describe("package.json", () => {
  it.each(Object.entries({ ...manifest.dependencies, ...manifest.peerDependencies }))(
    "accepts a range of %s, so a consumer can share its own copy",
    (_name, range) => {
      expect(range).toMatch(/^\^\d/)
    }
  )

  it("develops against one exact apache-arrow", () => {
    expect(manifest.devDependencies["apache-arrow"]).toMatch(EXACT)
  })
})
