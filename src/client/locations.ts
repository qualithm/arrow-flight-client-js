import type { FlightEndpoint } from "../gen/arrow/flight/Flight_pb.js"
import { FlightError } from "./errors.js"

/** The URI scheme by which a server says to redeem a ticket on the current connection. */
const REUSE_CONNECTION = "arrow-flight-reuse-connection"

/** The client URL scheme for each location scheme that names a Flight server. */
const SERVER_SCHEMES: ReadonlyMap<string, string> = new Map([
  ["grpc", "http"],
  ["grpc+tcp", "http"],
  ["grpc+tls", "https"]
])

/**
 * The servers an endpoint's ticket can be redeemed at, as client URLs in the
 * server's order of preference. Locations this client can't read from are left
 * out when there is another.
 *
 * @param endpoint - The endpoint to fetch
 * @param origin - The URL of the client that got the endpoint, for an endpoint
 * that names no location or asks to reuse the connection
 * @throws {FlightError} If this client can read from none of the locations
 */
export function endpointUrls({ location }: FlightEndpoint, origin: string): string[] {
  if (location.length === 0) {
    return [origin]
  }
  const encrypted = /^https:/i.test(origin)
  const urls: string[] = []
  const problems: string[] = []
  for (const { uri } of location) {
    const scheme = /^([a-z][a-z0-9+.-]*):/i.exec(uri)?.[1].toLowerCase() ?? ""
    const clientScheme = SERVER_SCHEMES.get(scheme)
    const address = /^[^:]*:\/\/([^/?#]+)/.exec(uri)?.[1]
    if (scheme === REUSE_CONNECTION) {
      urls.push(origin)
    } else if (clientScheme === undefined) {
      // The scheme alone: a presigned URL is itself a credential
      problems.push(`scheme "${scheme}" is not supported`)
    } else if (address === undefined || !URL.canParse(`${clientScheme}://${address}`)) {
      problems.push(`"${uri}" is not a valid URI`)
    } else if (encrypted && clientScheme === "http") {
      problems.push(`"${uri}" is not encrypted, as the connection to ${origin} is`)
    } else {
      urls.push(`${clientScheme}://${address}`)
    }
  }
  if (urls.length === 0) {
    throw new FlightError(`cannot fetch endpoint: location ${problems.join("; ")}`)
  }
  return urls
}
