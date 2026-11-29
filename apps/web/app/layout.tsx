import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "星际尘埃",
  description: "任务在 s3dfs 里排队。worker 领走租约，fork 一个进程来跑。",
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="zh-CN">
      <body>{children}</body>
    </html>
  );
}
