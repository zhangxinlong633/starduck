export class PreconditionFailed extends Error {
  readonly code = "PreconditionFailed";
  constructor(message = "条件写入被拒绝") {
    super(message);
    this.name = "PreconditionFailed";
  }
}

export class LeaseLost extends Error {
  readonly code = "LeaseLost";
  constructor(message = "租约已失效") {
    super(message);
    this.name = "LeaseLost";
  }
}

export class WorkerIdConflict extends Error {
  readonly code = "WorkerIdConflict";
  constructor(message: string) {
    super(message);
    this.name = "WorkerIdConflict";
  }
}

export class HttpError extends Error {
  constructor(
    readonly status: number,
    message: string,
    readonly code = "BadRequest",
  ) {
    super(message);
    this.name = "HttpError";
  }
}

export class StorageError extends Error {
  readonly code = "StorageError";
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
    this.name = "StorageError";
  }
}
