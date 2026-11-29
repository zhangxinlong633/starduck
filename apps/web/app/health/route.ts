import { proxy } from "../proxy";

export function GET(req: Request) {
  return proxy(req, "/health");
}
