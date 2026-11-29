const API = (process.env.STARDUST_API_URL ?? "http://127.0.0.1:9740").replace(/\/$/, "");

export async function proxy(req: Request, path: string): Promise<Response> {
  const url = new URL(req.url);
  const target = `${API}${path}${url.search}`;
  const headers = new Headers();
  const contentType = req.headers.get("content-type");
  if (contentType) headers.set("content-type", contentType);
  const token = process.env.STARDUST_TOKEN ?? "";
  if (token) headers.set("authorization", `Bearer ${token}`);
  const method = req.method.toUpperCase();
  const body = method === "GET" || method === "HEAD" ? undefined : await req.arrayBuffer();
  const res = await fetch(target, { method, headers, body, cache: "no-store" });
  const out = new Headers();
  const type = res.headers.get("content-type");
  if (type) out.set("content-type", type);
  return new Response(res.body, { status: res.status, headers: out });
}
