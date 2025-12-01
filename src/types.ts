import { type ZodSchema, z } from "zod";
import type { Connection, H3Connection } from "../quiche-napi/index.js";

export type Method = "READ" | "WRITE" | "MODIFY" | "DELETE" | "PROBE" | "CONNECT" | "TRACE";

export type StatusToken =
  | "ok"
  | "created"
  | "accepted"
  | "no_content"
  | "partial_content"
  | "moved_permanently"
  | "found"
  | "see_other"
  | "not_modified"
  | "temporary_redirect"
  | "permanent_redirect"
  | "bad_request"
  | "unauthorized"
  | "forbidden"
  | "not_found"
  | "method_not_allowed"
  | "conflict"
  | "gone"
  | "payload_too_large"
  | "too_many_requests"
  | "internal_error"
  | "not_implemented"
  | "bad_gateway"
  | "service_unavailable"
  | "gateway_timeout";

export interface Header {
  name: Buffer;
  value: Buffer;
}

export interface ClientState {
  conn: Connection;
  h3Conn: H3Connection | null;
  peer: string;
  pendingStreams: Map<number, StreamState>;
}

export interface StreamState {
  bodyChunks: Buffer[];
  finished: boolean;
}

export type RouteHandler = (req: Request, res: Response) => void | Promise<void>;

export type Middleware = (
  req: Request,
  res: Response,
  next: () => void | Promise<void>,
) => void | Promise<void>;

export interface ParsedHeaders {
  method: string;
  scheme: string;
  authority: string;
  path: string;
  headers: Map<string, string>;
}

export class Request {
  public readonly streamId: number;
  public readonly method: string;
  public readonly path: string;
  public readonly scheme: string;
  public readonly authority: string;
  public readonly headers: Map<string, string>;
  public readonly params: Map<string, string>;
  private client: ClientState;
  private bodyBuffer: Buffer | null = null;

  constructor(headers: Header[], streamId: number, client: ClientState) {
    this.streamId = streamId;
    this.client = client;
    this.headers = new Map();
    this.params = new Map();

    let method = "";
    let path = "";
    let scheme = "";
    let authority = "";

    for (const header of headers) {
      const name = header.name.toString();
      const value = header.value.toString();

      if (name === ":method") {
        method = value;
      } else if (name === ":path") {
        path = value;
      } else if (name === ":scheme") {
        scheme = value;
      } else if (name === ":authority") {
        authority = value;
      } else {
        this.headers.set(name, value);
      }
    }

    this.method = method;
    this.path = path;
    this.scheme = scheme;
    this.authority = authority;
  }

  get(headerName: string): string | undefined {
    return this.headers.get(headerName);
  }

  param(name: string): string | undefined {
    return this.params.get(name);
  }

  async body(): Promise<Buffer> {
    if (this.bodyBuffer !== null) {
      return this.bodyBuffer;
    }

    const streamState = this.client.pendingStreams.get(this.streamId);
    if (!streamState) {
      return Buffer.alloc(0);
    }

    if (!streamState.finished) {
      throw new Error("Body not fully received yet");
    }

    this.bodyBuffer = Buffer.concat(streamState.bodyChunks);
    return this.bodyBuffer;
  }

  async json<T = unknown>(): Promise<T> {
    const bodyBuf = await this.body();
    return JSON.parse(bodyBuf.toString("utf-8")) as T;
  }

  async text(): Promise<string> {
    const bodyBuf = await this.body();
    return bodyBuf.toString("utf-8");
  }

  async parse<T extends ZodSchema>(schema: T): Promise<z.infer<T>> {
    const bodyBuf = await this.body();
    const data = JSON.parse(bodyBuf.toString("utf-8"));
    return schema.parse(data);
  }

  async validate<T extends ZodSchema>(
    schema: T,
  ): Promise<{ success: true; data: z.infer<T> } | { success: false; error: z.ZodError }> {
    try {
      const bodyBuf = await this.body();
      const data = JSON.parse(bodyBuf.toString("utf-8"));
      const result = schema.safeParse(data);

      if (result.success) {
        return { success: true, data: result.data };
      }
      return { success: false, error: result.error };
    } catch (error) {
      return {
        success: false,
        error: new z.ZodError([
          {
            code: "custom",
            path: [],
            message: error instanceof Error ? error.message : "Invalid JSON",
          },
        ]),
      };
    }
  }
}

export class Response {
  private streamId: number;
  private client: ClientState;
  private headersSent = false;
  private statusToken: StatusToken = "ok";
  private responseHeaders = new Map<string, string>();

  constructor(streamId: number, client: ClientState) {
    this.streamId = streamId;
    this.client = client;
  }

  status(token: StatusToken): this {
    if (this.headersSent) {
      throw new Error("Headers already sent");
    }
    this.statusToken = token;
    return this;
  }

  header(name: string, value: string): this {
    if (this.headersSent) {
      throw new Error("Headers already sent");
    }
    this.responseHeaders.set(name, value);
    return this;
  }

  private sendHeaders(fin = false): void {
    if (this.headersSent) {
      return;
    }

    const headers: Header[] = [
      { name: Buffer.from(":status"), value: Buffer.from(this.statusToken) },
    ];

    for (const [name, value] of this.responseHeaders.entries()) {
      headers.push({
        name: Buffer.from(name),
        value: Buffer.from(value),
      });
    }

    if (!this.client.h3Conn) {
      throw new Error("H3 connection not established");
    }

    this.client.h3Conn.sendResponse(this.client.conn, this.streamId, headers, fin);
    this.headersSent = true;
  }

  send(body: string | Buffer): void {
    this.sendHeaders(false);

    const bodyBuffer = typeof body === "string" ? Buffer.from(body, "utf-8") : body;

    if (!this.client.h3Conn) {
      throw new Error("H3 connection not established");
    }

    this.client.h3Conn.sendBody(this.client.conn, this.streamId, bodyBuffer, true);
  }

  json(obj: unknown): void {
    this.header("content-type", "application/json");
    this.send(JSON.stringify(obj));
  }

  text(text: string): void {
    this.header("content-type", "text/plain");
    this.send(text);
  }

  html(html: string): void {
    this.header("content-type", "text/html");
    this.send(html);
  }

  end(): void {
    this.sendHeaders(true);
  }

  validationError(error: z.ZodError): void {
    this.status("bad_request").json({
      error: "Validation failed",
      issues: error.issues.map((e) => ({
        path: e.path.join("."),
        message: e.message,
        code: e.code,
      })),
    });
  }
}
