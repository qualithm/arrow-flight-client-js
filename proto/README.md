# Vendored Protocol Buffers

This directory contains vendored Protocol Buffer definitions from the Apache Arrow project.

## Source

- **Repository:** https://github.com/apache/arrow
- **Path:** `format/Flight.proto`, `format/FlightSql.proto`
- **Commit:** `aae49e8ba20a021d096288fef261c12d98d0a114`
- **Date:** 2026-03-02

## Files

| File                           | Description                  |
| ------------------------------ | ---------------------------- |
| `arrow/flight/Flight.proto`    | Arrow Flight RPC definitions |
| `arrow/flight/FlightSql.proto` | Arrow Flight SQL extensions  |

## Updating

Pick the apache/arrow commit to vendor, then fetch both files from it:

```bash
commit=aae49e8ba20a021d096288fef261c12d98d0a114

curl -fsSL "https://raw.githubusercontent.com/apache/arrow/$commit/format/Flight.proto" \
  -o proto/arrow/flight/Flight.proto

curl -fsSL "https://raw.githubusercontent.com/apache/arrow/$commit/format/FlightSql.proto" \
  -o proto/arrow/flight/FlightSql.proto
```

In the same change, record the new commit and date above and in the command, then regenerate the
TypeScript code with:

```bash
bun run generate:proto
```

Commit the generator's raw output. Never edit `src/gen` by hand: `bun run lint` runs
`bun run check:proto`, which regenerates the code and fails on any difference.

## License

These files are licensed under the Apache License 2.0, as noted in their headers.
