import dgram from "node:dgram";
import lib from "../quiche-napi";
// import {
//   Config,
//   Connection,
//   generateCid,
//   H3Config,
//   H3Connection,
//   nwepAlpn,
//   PROTOCOL_VERSION,
// } from "../quiche-napi/index.js";
import type {
  ClientState,
  Header,
  Method,
  Middleware,
  RouteHandler,
  StreamState,
} from "./types.js";
import { Request, Response } from "./types.js";

export interface VelocityOptions {
  host?: string;
  port: number;
  certPath?: string;
  keyPath?: string;
  maxIdleTimeout?: number;
  maxData?: number;
  maxStreamData?: number;
  maxStreams?: number;
  verifyPeer?: boolean;
  ipv6?: boolean;
}

const PROTOCOL_SCHEME = "web";

export class Velocity {
  private routes = new Map<string, RouteHandler>();
  private middlewares: Middleware[] = [];
  private clients = new Map<string, ClientState>();
  private socket: dgram.Socket | null = null;
  private config: lib.Config;
  private h3Config: lib.H3Config;
  private options: Required<VelocityOptions>;
  private timeoutInterval: NodeJS.Timeout | null = null;

  constructor(options: VelocityOptions) {
    this.options = {
      host: options.host ?? ((options.ipv6 ?? true) ? "::1" : "127.0.0.1"),
      port: options.port,
      certPath: options.certPath ?? "",
      keyPath: options.keyPath ?? "",
      maxIdleTimeout: options.maxIdleTimeout ?? 5000,
      maxData: options.maxData ?? 10_000_000,
      maxStreamData: options.maxStreamData ?? 1_000_000,
      maxStreams: options.maxStreams ?? 100,
      verifyPeer: options.verifyPeer ?? false,
      ipv6: options.ipv6 ?? true,
    };

    this.config = new lib.Config(lib.PROTOCOL_VERSION);
    this.h3Config = new lib.H3Config();

    this.configureQuic();
  }

  private configureQuic(): void {
    if (this.options.certPath && this.options.keyPath) {
      this.config.loadCertChainFromPemFile(this.options.certPath);
      this.config.loadPrivKeyFromPemFile(this.options.keyPath);
    }

    this.config.verifyPeer(this.options.verifyPeer);
    this.config.setApplicationProtos(lib.nwepAlpn());
    this.config.setMaxIdleTimeout(this.options.maxIdleTimeout);
    this.config.setInitialMaxData(this.options.maxData);
    this.config.setInitialMaxStreamDataBidiLocal(this.options.maxStreamData);
    this.config.setInitialMaxStreamDataBidiRemote(this.options.maxStreamData);
    this.config.setInitialMaxStreamDataUni(this.options.maxStreamData);
    this.config.setInitialMaxStreamsBidi(this.options.maxStreams);
    this.config.setInitialMaxStreamsUni(this.options.maxStreams);
  }

  use(middleware: Middleware): this {
    this.middlewares.push(middleware);
    return this;
  }

  read(path: string, handler: RouteHandler): this {
    this.addRoute("READ", path, handler);
    return this;
  }

  write(path: string, handler: RouteHandler): this {
    this.addRoute("WRITE", path, handler);
    return this;
  }

  modify(path: string, handler: RouteHandler): this {
    this.addRoute("MODIFY", path, handler);
    return this;
  }

  delete(path: string, handler: RouteHandler): this {
    this.addRoute("DELETE", path, handler);
    return this;
  }

  probe(path: string, handler: RouteHandler): this {
    this.addRoute("PROBE", path, handler);
    return this;
  }

  trace(path: string, handler: RouteHandler): this {
    this.addRoute("TRACE", path, handler);
    return this;
  }

  all(path: string, handler: RouteHandler): this {
    const methods: Method[] = ["READ", "WRITE", "MODIFY", "DELETE", "PROBE", "TRACE"];
    for (const method of methods) {
      this.addRoute(method, path, handler);
    }
    return this;
  }

  private addRoute(method: Method, path: string, handler: RouteHandler): void {
    const key = `${method}:${path}`;
    this.routes.set(key, handler);
  }

  private matchRoute(method: string, path: string): RouteHandler | undefined {
    const key = `${method}:${path}`;
    return this.routes.get(key);
  }

  private async runMiddleware(req: Request, res: Response): Promise<boolean> {
    let index = 0;
    let nextCalled = false;

    const next = async (): Promise<void> => {
      nextCalled = true;
      if (index < this.middlewares.length) {
        const middleware = this.middlewares[index];
        if (!middleware) return;
        index++;
        nextCalled = false;
        await middleware(req, res, next);
      }
    };

    await next();

    return nextCalled || index >= this.middlewares.length;
  }

  private async handleRequest(
    headers: Header[],
    streamId: number,
    client: ClientState,
  ): Promise<void> {
    const req = new Request(headers, streamId, client);
    const res = new Response(streamId, client);

    try {
      const shouldContinue = await this.runMiddleware(req, res);

      if (!shouldContinue) {
        return;
      }

      const handler = this.matchRoute(req.method, req.path);

      if (!handler) {
        res.status("not_found").json({ error: "Not Found" });
        return;
      }

      await handler(req, res);
    } catch (error) {
      console.error("Error handling request:", error);
      try {
        res.status("internal_error").json({
          error: "Internal Server Error",
        });
      } catch {
        // Headers may already be sent
      }
    }
  }

  private async processH3Events(client: ClientState): Promise<void> {
    if (!client.h3Conn) return;

    while (true) {
      const event = client.h3Conn.poll(client.conn);
      if (!event) break;

      if (event.eventType === "headers") {
        const streamState: StreamState = {
          bodyChunks: [],
          finished: false,
        };
        client.pendingStreams.set(event.streamId, streamState);
      } else if (event.eventType === "data") {
        const buf = Buffer.allocUnsafe(65535);
        const result = client.h3Conn.recvBody(client.conn, event.streamId, buf);

        if (result !== null) {
          const streamState = client.pendingStreams.get(event.streamId);
          if (streamState) {
            streamState.bodyChunks.push(buf.subarray(0, result.bytes));
            if (result.fin) {
              streamState.finished = true;
            }
          }
        }
      } else if (event.eventType === "finished") {
        const streamState = client.pendingStreams.get(event.streamId);
        if (streamState) {
          streamState.finished = true;
          await this.handleRequest(event.headers ?? [], event.streamId, client);
          client.pendingStreams.delete(event.streamId);
        }
      } else if (event.eventType === "reset") {
        client.pendingStreams.delete(event.streamId);
      }
    }
  }

  private sendPendingPackets(client: ClientState, rinfo?: dgram.RemoteInfo): void {
    if (!this.socket) return;

    const out = Buffer.allocUnsafe(1350);
    while (true) {
      const len = client.conn.send(out);
      if (len === null) break;

      if (rinfo) {
        this.socket.send(out.subarray(0, len), rinfo.port, rinfo.address);
      } else {
        const [addr, port] = client.peer.split(":");
        if (addr && port) {
          this.socket.send(out.subarray(0, len), parseInt(port, 10), addr);
        }
      }
    }
  }

  private handleIncomingPacket(msg: Buffer, rinfo: dgram.RemoteInfo): void {
    const from = `${rinfo.address}:${rinfo.port}`;
    let client = this.clients.get(from);

    if (!client) {
      const scid = lib.generateCid(16);
      const localAddr = this.options.ipv6
        ? `[${this.options.host}]:${this.options.port}`
        : `${this.options.host}:${this.options.port}`;

      try {
        const conn = lib.Connection.accept(scid, null, localAddr, from, this.config);

        client = {
          conn,
          h3Conn: null,
          peer: from,
          pendingStreams: new Map(),
        };

        this.clients.set(from, client);
      } catch (error) {
        console.error("Failed to accept connection:", error);
        return;
      }
    }

    try {
      client.conn.recv(msg, from);
    } catch (error) {
      const err = error as Error;
      if (err.message !== "Done") {
        console.error("Error receiving packet:", error);
      }
    }

    if (client.conn.isEstablished() && !client.h3Conn) {
      try {
        client.h3Conn = lib.H3Connection.withTransport(client.conn, this.h3Config);
      } catch (error) {
        console.error("Failed to establish H3 connection:", error);
      }
    }

    this.processH3Events(client).catch((error) => {
      console.error("Error processing H3 events:", error);
    });

    this.sendPendingPackets(client, rinfo);

    if (client.conn.isClosed()) {
      this.clients.delete(from);
    }
  }

  private setupTimeoutHandler(): void {
    this.timeoutInterval = setInterval(() => {
      for (const [peer, client] of this.clients.entries()) {
        const timeout = client.conn.timeout();

        if (timeout !== null) {
          client.conn.onTimeout();
          this.sendPendingPackets(client);
        }

        if (client.conn.isClosed()) {
          this.clients.delete(peer);
        }
      }
    }, 10);
  }

  listen(callback?: () => void): void {
    const socketType = this.options.ipv6 ? "udp6" : "udp4";
    this.socket = dgram.createSocket(socketType);

    this.socket.on("message", (msg, rinfo) => {
      this.handleIncomingPacket(msg, rinfo);
    });

    this.socket.on("error", (err) => {
      console.error("Socket error:", err);
    });

    this.socket.bind(this.options.port, this.options.host, () => {
      const hostDisplay = this.options.ipv6 ? `[${this.options.host}]` : this.options.host;
      console.log(
        `Velocity server listening on ${PROTOCOL_SCHEME}://${hostDisplay}:${this.options.port}`,
      );
      this.setupTimeoutHandler();
      callback?.();
    });
  }

  close(): void {
    if (this.timeoutInterval) {
      clearInterval(this.timeoutInterval);
      this.timeoutInterval = null;
    }

    for (const [peer, client] of this.clients.entries()) {
      try {
        client.conn.close(true, 0, Buffer.from("Server closing"));
      } catch {
        // Ignore errors during shutdown
      }
      this.clients.delete(peer);
    }

    if (this.socket) {
      this.socket.close();
      this.socket = null;
    }
  }
}

export { PROTOCOL_SCHEME };
