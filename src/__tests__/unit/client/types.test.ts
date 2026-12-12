import { describe, expect, it } from "vitest"

import {
  DEFAULT_READ_MAX_BYTES,
  DEFAULT_TIMEOUT_MS,
  resolveOptions
} from "../../../client/types.js"

describe("DEFAULT_TIMEOUT_MS", () => {
  it("is 30 seconds", () => {
    expect(DEFAULT_TIMEOUT_MS).toBe(30_000)
  })
})

describe("DEFAULT_READ_MAX_BYTES", () => {
  it("is 64 MiB", () => {
    expect(DEFAULT_READ_MAX_BYTES).toBe(64 * 1024 * 1024)
  })
})

describe("resolveOptions", () => {
  it("applies the default read cap and leaves the other transport limits unset", () => {
    const result = resolveOptions({ url: "https://example.com" })

    expect(result.readMaxBytes).toBe(DEFAULT_READ_MAX_BYTES)
    expect(result.writeMaxBytes).toBeUndefined()
    expect(result.sendCompression).toBeUndefined()
    expect(result.acceptCompression).toBeUndefined()
  })

  it("uses the provided message size limits", () => {
    const result = resolveOptions({
      url: "https://example.com",
      readMaxBytes: 1024,
      writeMaxBytes: 2048
    })

    expect(result.readMaxBytes).toBe(1024)
    expect(result.writeMaxBytes).toBe(2048)
  })

  it("returns url unchanged", () => {
    const result = resolveOptions({ url: "https://flight.example.com:8815" })

    expect(result.url).toBe("https://flight.example.com:8815")
  })

  it("applies default timeout when not provided", () => {
    const result = resolveOptions({ url: "https://example.com" })

    expect(result.timeoutMs).toBe(DEFAULT_TIMEOUT_MS)
  })

  it("uses provided timeout when specified", () => {
    const result = resolveOptions({
      url: "https://example.com",
      timeoutMs: 5000
    })

    expect(result.timeoutMs).toBe(5000)
  })

  it("preserves headers when provided", () => {
    const headers = { Authorization: "Bearer token123", "X-Custom": "value" }
    const result = resolveOptions({
      url: "https://example.com",
      headers
    })

    expect(result.headers).toEqual(headers)
  })

  it("leaves headers undefined when not provided", () => {
    const result = resolveOptions({ url: "https://example.com" })

    expect(result.headers).toBeUndefined()
  })

  it("handles all options together", () => {
    const result = resolveOptions({
      url: "https://flight.example.com:8815",
      headers: { Authorization: "Bearer xyz" },
      timeoutMs: 60000
    })

    expect(result.url).toBe("https://flight.example.com:8815")
    expect(result.headers).toEqual({ Authorization: "Bearer xyz" })
    expect(result.timeoutMs).toBe(60000)
  })

  it("accepts zero timeout", () => {
    const result = resolveOptions({
      url: "https://example.com",
      timeoutMs: 0
    })

    // 0 is falsy but should still be used (not replaced with default)
    // The nullish coalescing operator (??) should handle this correctly
    expect(result.timeoutMs).toBe(0)
  })

  describe("bearer auth", () => {
    it("keeps the bearer token out of the stored headers", () => {
      const result = resolveOptions({
        url: "https://example.com",
        auth: { type: "bearer", token: "my-token" }
      })

      expect(result.headers).toBeUndefined()
      expect(result.auth).toEqual({ type: "bearer", token: "my-token" })
    })

    it("preserves existing headers unchanged with bearer auth", () => {
      const result = resolveOptions({
        url: "https://example.com",
        headers: { "X-Custom": "value" },
        auth: { type: "bearer", token: "my-token" }
      })

      expect(result.headers).toEqual({ "X-Custom": "value" })
    })
  })

  describe("basic auth", () => {
    it("preserves basic auth config without modifying headers", () => {
      const result = resolveOptions({
        url: "https://example.com",
        auth: { type: "basic", credentials: { username: "user", password: "pass" } }
      })

      // Basic auth doesn't add headers immediately - handshake is required
      expect(result.headers).toBeUndefined()
      expect(result.auth).toEqual({
        type: "basic",
        credentials: { username: "user", password: "pass" }
      })
    })
  })

  describe("tls options", () => {
    it("preserves TLS options", () => {
      const result = resolveOptions({
        url: "https://example.com",
        tls: {
          cert: "cert-data",
          key: "key-data",
          ca: "ca-data",
          rejectUnauthorized: true
        }
      })

      expect(result.tls).toEqual({
        cert: "cert-data",
        key: "key-data",
        ca: "ca-data",
        rejectUnauthorized: true
      })
    })
  })

  describe("nodeOptions", () => {
    it("preserves nodeOptions", () => {
      const nodeOptions = { timeout: 5000 }
      const result = resolveOptions({
        url: "https://example.com",
        nodeOptions
      })

      expect(result.nodeOptions).toEqual(nodeOptions)
    })
  })
})
