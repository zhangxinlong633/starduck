const NAME = /^[a-z0-9](?:[a-z0-9-]{0,62})$/;

/** 未指定时不划分命名空间。 */
export function namespaceName(raw: string | undefined | null): string | null {
  const name = (raw ?? "").trim();
  if (!name) return null;
  if (!NAME.test(name)) {
    throw new Error("namespace 只允许小写字母、数字和连字符");
  }
  return name;
}

/** 任务的日志、结果和载荷放在命名空间下。任务单本身仍按 id 放在 jobs/，方便领取。 */
export function jobObjectKey(namespace: string | null | undefined, id: string, leaf: string): string {
  return namespace ? `ns/${namespace}/jobs/${id}/${leaf}` : `jobs/${id}/${leaf}`;
}
