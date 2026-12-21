import { expect, it } from "vitest"

import { FlightError } from "../../client/errors.js"

it("throws an error naming the supported runtimes when it loads", async () => {
  const error = await import("../../unsupported.js").catch((thrown: unknown) => thrown)
  expect(error).toBeInstanceOf(FlightError)
  expect((error as FlightError).message).toMatch(/browser or Worker.*Node\.js, Bun or Deno/)
})
