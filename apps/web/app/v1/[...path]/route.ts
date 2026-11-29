import { proxy } from "../../proxy";

type Ctx = { params: Promise<{ path: string[] }> };

async function forward(req: Request, ctx: Ctx) {
  const { path } = await ctx.params;
  return proxy(req, `/v1/${path.map(encodeURIComponent).join("/")}`);
}

export function GET(req: Request, ctx: Ctx) { return forward(req, ctx); }
export function POST(req: Request, ctx: Ctx) { return forward(req, ctx); }
export function PUT(req: Request, ctx: Ctx) { return forward(req, ctx); }
export function DELETE(req: Request, ctx: Ctx) { return forward(req, ctx); }
