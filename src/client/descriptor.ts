import { create } from "@bufbuild/protobuf"

import {
  type FlightData,
  FlightDataSchema,
  type FlightDescriptor,
  FlightDescriptor_DescriptorType as DescriptorType,
  FlightDescriptorSchema
} from "../gen/arrow/flight/Flight_pb.js"
import type { FlightDescriptorInput } from "./types.js"

/**
 * Creates the protobuf message for a descriptor.
 *
 * @param input - The path or command
 * @returns The descriptor to send
 */
export function toFlightDescriptor(input: FlightDescriptorInput): FlightDescriptor {
  return input.type === "path"
    ? create(FlightDescriptorSchema, { type: DescriptorType.PATH, path: input.path })
    : create(FlightDescriptorSchema, { type: DescriptorType.CMD, cmd: input.cmd })
}

/**
 * Attach a descriptor to the first message of an upload, as DoPut requires.
 *
 * @param data - The messages to upload, such as `encodeTableToFlightData` yields
 * @param descriptor - What the upload is for: a dataset path or a command
 * @yields The same messages, the first carrying the descriptor; with no
 * messages, one that carries only the descriptor
 *
 * @example
 * ```ts
 * const upload = withDescriptor(encodeTableToFlightData(table), {
 *   type: "path",
 *   path: ["my", "table"]
 * })
 * for await (const result of client.doPut(upload)) {
 *   console.log("server acknowledged:", result.appMetadata)
 * }
 * ```
 */
export async function* withDescriptor(
  data: AsyncIterable<FlightData> | Iterable<FlightData>,
  descriptor: FlightDescriptorInput
): AsyncGenerator<FlightData> {
  let flightDescriptor: FlightDescriptor | undefined = toFlightDescriptor(descriptor)
  for await (const message of data) {
    if (flightDescriptor === undefined) {
      yield message
      continue
    }
    const { dataHeader, appMetadata, dataBody } = message
    yield create(FlightDataSchema, { flightDescriptor, dataHeader, appMetadata, dataBody })
    flightDescriptor = undefined
  }
  if (flightDescriptor !== undefined) {
    yield create(FlightDataSchema, { flightDescriptor })
  }
}
