const port = process.env.STARDUST_API_PORT ?? "9740";
const args = process.argv.slice(2);
let shell;
let key;
for (let i = 0; i < args.length; i += 1) {
  if (args[i] === "--shell") shell = args[++i];
  else if (args[i] === "--idempotency-key") key = args[++i];
}
if (!shell || !key) {
  console.error("用法: pnpm submit -- --shell <命令> --idempotency-key <键>");
  process.exit(1);
}
const headers = { "content-type": "application/json" };
if (process.env.STARDUST_TOKEN) headers.authorization = `Bearer ${process.env.STARDUST_TOKEN}`;
const res = await fetch(`http://127.0.0.1:${port}/v1/jobs`, {
  method: "POST",
  headers,
  body: JSON.stringify({ shell, idempotencyKey: key }),
});
const text = await res.text();
console.log(text);
if (!res.ok) process.exit(1);
