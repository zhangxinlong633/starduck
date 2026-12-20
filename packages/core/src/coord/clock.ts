/**
 * 以 s3dfs 服务器的 Date 头为准的时钟。心跳写入时间和过期判断都用它，
 * 各机本地时钟差几十秒也不会误判在线或离线。Date 头只精确到秒。
 */
export class ServerClock {
  private offset = 0;
  private synced = false;

  constructor(private local: () => number = () => Date.now()) {}

  now(): number {
    return this.local() + this.offset;
  }

  localNow(): number {
    return this.local();
  }

  /** 本机比服务器快多少毫秒；没对过时为 0。 */
  get skewMs(): number {
    return Math.round(-this.offset);
  }

  get isSynced(): boolean {
    return this.synced;
  }

  observe(dateHeader: string | null | undefined, sentAt: number, receivedAt: number): void {
    if (!dateHeader) return;
    const server = Date.parse(dateHeader);
    if (!Number.isFinite(server)) return;
    const mid = sentAt + (receivedAt - sentAt) / 2;
    this.offset = server + 500 - mid;
    this.synced = true;
  }
}
