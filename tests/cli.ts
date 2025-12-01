import dgram from "node:dgram";
import readline from "node:readline";
import {
  Config,
  Connection,
  generateCid,
  H3Config,
  H3Connection,
  nwepAlpn,
  PROTOCOL_VERSION,
} from "../quiche-napi/index.js";

// Parse command line arguments
const args = process.argv.slice(2);
const getArg = (name: string): string | undefined => {
  const index = args.indexOf(name);
  return index !== -1 && index + 1 < args.length ? args[index + 1] : undefined;
};

const cmdHost = getArg("--host") || getArg("-h");
const cmdPort = getArg("--port") || getArg("-p");
const cmdMethod = getArg("--method") || getArg("-m");
const cmdPath = getArg("--path") || getArg("-r");

interface RequestState {
  streamId: number;
  method: string;
  path: string;
  responseHeaders: Array<{ name: string; value: string }>;
  responseBody: Buffer[];
  complete: boolean;
}

class VelocityClient {
  private socket: dgram.Socket | null = null;
  private conn: Connection | null = null;
  private h3Conn: H3Connection | null = null;
  private config: Config;
  private h3Config: H3Config;
  private timeoutInterval: NodeJS.Timeout | null = null;
  private host = "::1";
  private port = 4433;
  private ipv6 = true;
  private requests = new Map<number, RequestState>();
  private rl: readline.Interface | null = null;
  private isConnected = false;
  private isConnecting = false;

  constructor() {
    this.config = new Config(PROTOCOL_VERSION);
    this.config.verifyPeer(false);
    this.config.setApplicationProtos(nwepAlpn());
    this.config.setMaxIdleTimeout(5000);
    this.config.setInitialMaxData(10_000_000);
    this.config.setInitialMaxStreamDataBidiLocal(1_000_000);
    this.config.setInitialMaxStreamDataBidiRemote(1_000_000);
    this.config.setInitialMaxStreamDataUni(1_000_000);
    this.config.setInitialMaxStreamsBidi(100);
    this.config.setInitialMaxStreamsUni(100);

    this.h3Config = new H3Config();
  }

  async promptInput(question: string): Promise<string> {
    return new Promise((resolve) => {
      if (!this.rl) {
        this.rl = readline.createInterface({
          input: process.stdin,
          output: process.stdout,
        });
      }

      this.rl.question(question, (answer) => {
        resolve(answer.trim());
      });
    });
  }

  async connect(host: string, port: number): Promise<void> {
    if (this.isConnected || this.isConnecting) {
      console.log("Already connected or connecting");
      return;
    }

    this.isConnecting = true;
    this.host = host;
    this.port = port;

    // Auto-detect IPv6
    this.ipv6 = host.includes(":") || host === "localhost";

    const socketType = this.ipv6 ? "udp6" : "udp4";
    this.socket = dgram.createSocket(socketType);

    const scid = generateCid(16);
    const localAddr = this.ipv6 ? "[::]:0" : "0.0.0.0:0";
    const remoteAddr = this.ipv6 ? `[${this.host}]:${this.port}` : `${this.host}:${this.port}`;

    this.conn = Connection.connect(scid, localAddr, remoteAddr, this.config);

    this.socket.on("message", (msg, rinfo) => this.handleMessage(msg, rinfo));
    this.socket.on("error", (err) => {
      console.error("Socket error:", err);
      this.close();
    });

    this.setupTimeoutHandler();

    return new Promise((resolve, reject) => {
      const connectTimeout = setTimeout(() => {
        reject(new Error("Connection timeout"));
        this.close();
      }, 5000);

      this.socket?.bind(() => {
        console.log(
          `Connecting to web://${this.ipv6 ? `[${this.host}]` : this.host}:${this.port}...`,
        );

        const out = Buffer.allocUnsafe(1350);
        const len = this.conn?.send(out);
        if (len !== null && len !== undefined && this.socket) {
          this.socket.send(out.subarray(0, len), this.port, this.host);
        }

        // Wait for connection to be established
        const checkInterval = setInterval(() => {
          if (this.isConnected) {
            clearInterval(checkInterval);
            clearTimeout(connectTimeout);
            resolve();
          }
        }, 10);
      });
    });
  }

  private handleMessage(msg: Buffer, rinfo: dgram.RemoteInfo): void {
    if (!this.conn) return;

    try {
      const fromAddr = this.ipv6
        ? `[${rinfo.address}]:${rinfo.port}`
        : `${rinfo.address}:${rinfo.port}`;
      this.conn.recv(msg, fromAddr);
    } catch (error) {
      const err = error as Error;
      if (err.message !== "Done") {
        console.error("Error receiving:", error);
      }
    }

    if (this.conn.isEstablished() && !this.h3Conn) {
      this.h3Conn = H3Connection.withTransport(this.conn, this.h3Config);
      this.isConnected = true;
      this.isConnecting = false;
      console.log("✓ Connected!\n");
    }

    if (this.h3Conn) {
      this.processH3Events();
    }

    this.sendPendingPackets();

    if (this.conn.isClosed()) {
      console.log("\nConnection closed by server");
      this.close();
    }
  }

  private processH3Events(): void {
    if (!this.h3Conn || !this.conn) return;

    while (true) {
      const event = this.h3Conn.poll(this.conn);
      if (!event) break;

      if (event.eventType === "headers") {
        const req = this.requests.get(event.streamId);
        if (req) {
          req.responseHeaders = (event.headers || []).map((h: { name: Buffer; value: Buffer }) => ({
            name: h.name.toString(),
            value: h.value.toString(),
          }));
        }
      } else if (event.eventType === "data") {
        const buf = Buffer.allocUnsafe(65535);
        const result = this.h3Conn.recvBody(this.conn, event.streamId, buf);

        if (result !== null && result.bytes > 0) {
          const req = this.requests.get(event.streamId);
          if (req) {
            req.responseBody.push(buf.subarray(0, result.bytes));
          }
        }
      } else if (event.eventType === "finished") {
        const req = this.requests.get(event.streamId);
        if (req) {
          req.complete = true;
          this.displayResponse(req);
          this.requests.delete(event.streamId);
        }
      } else if (event.eventType === "reset") {
        console.error(`Stream ${event.streamId} was reset`);
        this.requests.delete(event.streamId);
      }
    }
  }

  private displayResponse(req: RequestState): void {
    console.log(`\n${req.method} ${req.path}`);
    console.log("─".repeat(60));

    // Display status
    const statusHeader = req.responseHeaders.find((h) => h.name === ":status");
    if (statusHeader) {
      console.log(`Status: ${statusHeader.value}`);
    }

    // Display headers
    const otherHeaders = req.responseHeaders.filter((h) => !h.name.startsWith(":"));
    if (otherHeaders.length > 0) {
      console.log("\nHeaders:");
      for (const header of otherHeaders) {
        console.log(`  ${header.name}: ${header.value}`);
      }
    }

    // Display body
    if (req.responseBody.length > 0) {
      const body = Buffer.concat(req.responseBody).toString("utf-8");
      console.log("\nBody:");

      // Try to pretty-print JSON
      try {
        const json = JSON.parse(body);
        console.log(JSON.stringify(json, null, 2));
      } catch {
        console.log(body);
      }
    }

    console.log("─".repeat(60));
    console.log();
  }

  private sendPendingPackets(): void {
    if (!this.conn || !this.socket) return;

    const out = Buffer.allocUnsafe(1350);
    while (true) {
      const len = this.conn.send(out);
      if (len === null) break;
      this.socket.send(out.subarray(0, len), this.port, this.host);
    }
  }

  private setupTimeoutHandler(): void {
    this.timeoutInterval = setInterval(() => {
      if (!this.conn) return;

      const timeout = this.conn.timeout();
      if (timeout !== null) {
        this.conn.onTimeout();
        this.sendPendingPackets();
      }

      if (this.conn.isClosed()) {
        this.close();
      }
    }, 10);
  }

  async sendRequest(method: string, path: string, body?: string): Promise<void> {
    if (!this.isConnected || !this.h3Conn || !this.conn) {
      console.error("Not connected. Please connect first.");
      return;
    }

    const headers = [
      { name: Buffer.from(":method"), value: Buffer.from(method) },
      { name: Buffer.from(":scheme"), value: Buffer.from("web") },
      {
        name: Buffer.from(":authority"),
        value: Buffer.from(this.ipv6 ? `[${this.host}]:${this.port}` : `${this.host}:${this.port}`),
      },
      { name: Buffer.from(":path"), value: Buffer.from(path) },
    ];

    const hasBody = body && body.length > 0;
    if (hasBody) {
      headers.push({
        name: Buffer.from("content-type"),
        value: Buffer.from("application/json"),
      });
      headers.push({
        name: Buffer.from("content-length"),
        value: Buffer.from(body.length.toString()),
      });
    }

    const streamId = this.h3Conn.sendRequest(this.conn, headers, !hasBody);

    this.requests.set(streamId, {
      streamId,
      method,
      path,
      responseHeaders: [],
      responseBody: [],
      complete: false,
    });

    if (hasBody) {
      this.h3Conn.sendBody(this.conn, streamId, Buffer.from(body, "utf-8"), true);
    }

    this.sendPendingPackets();
  }

  async startREPL(): Promise<void> {
    console.log("\nVelocity Browser - web:// protocol client");
    console.log("─".repeat(60));
    console.log("Commands:");
    console.log("  <METHOD> <PATH> [JSON]  - Send a request");
    console.log("  quit, exit              - Exit the browser");
    console.log("  help                    - Show this help");
    console.log("\nMethods: READ, WRITE, MODIFY, DELETE, PROBE, TRACE");
    console.log("─".repeat(60));
    console.log();

    while (true) {
      const input = await this.promptInput("> ");

      if (!input) continue;

      const lower = input.toLowerCase();
      if (lower === "quit" || lower === "exit") {
        this.close();
        process.exit(0);
      }

      if (lower === "help") {
        console.log("\nCommands:");
        console.log("  READ /path              - Retrieve a resource");
        console.log("  WRITE /path {json}      - Create/replace a resource");
        console.log("  MODIFY /path {json}     - Partially update a resource");
        console.log("  DELETE /path            - Delete a resource");
        console.log("  PROBE /path             - Query capabilities");
        console.log("  TRACE /path             - Diagnostic echo");
        console.log("\nExamples:");
        console.log("  READ /");
        console.log("  READ /users/123");
        console.log('  WRITE /users {"name":"John","email":"john@example.com"}');
        console.log('  MODIFY /users/123 {"name":"Jane"}');
        console.log("  DELETE /users/123\n");
        continue;
      }

      // Parse command: METHOD PATH [BODY]
      const parts = input.match(/^(\w+)\s+(\S+)(?:\s+(.+))?$/);
      if (!parts) {
        console.error("Invalid command. Use: <METHOD> <PATH> [JSON]");
        console.log("Example: READ /users");
        continue;
      }

      const method = parts[1];
      const path = parts[2];
      const body = parts[3];

      if (!method || !path) {
        console.error("Invalid command. Use: <METHOD> <PATH> [JSON]");
        continue;
      }

      const validMethods = ["READ", "WRITE", "MODIFY", "DELETE", "PROBE", "TRACE", "CONNECT"];

      if (!validMethods.includes(method.toUpperCase())) {
        console.error(`Invalid method: ${method}`);
        console.log(`Valid methods: ${validMethods.join(", ")}`);
        continue;
      }

      await this.sendRequest(method.toUpperCase(), path, body);
    }
  }

  close(): void {
    if (this.timeoutInterval) {
      clearInterval(this.timeoutInterval);
      this.timeoutInterval = null;
    }

    if (this.conn) {
      try {
        this.conn.close(true, 0, Buffer.from("Client closing"));
      } catch {
        // Ignore
      }
    }

    if (this.socket) {
      this.socket.close();
      this.socket = null;
    }

    if (this.rl) {
      this.rl.close();
      this.rl = null;
    }

    this.isConnected = false;
    this.isConnecting = false;
  }
}

async function main(): Promise<void> {
  const client = new VelocityClient();

  try {
    let host = cmdHost;
    let port = cmdPort ? parseInt(cmdPort, 10) : undefined;

    // Interactive mode if no args provided
    if (!host) {
      host = await client.promptInput("Host (default: ::1): ");
      host = host || "::1";
    }

    if (!port) {
      const portStr = await client.promptInput("Port (default: 4433): ");
      port = portStr ? parseInt(portStr, 10) : 4433;
    }

    await client.connect(host, port);

    // If method and path provided, send single request and exit
    if (cmdMethod && cmdPath) {
      await client.sendRequest(cmdMethod.toUpperCase(), cmdPath);

      // Wait for response
      await new Promise((resolve) => setTimeout(resolve, 1000));
      client.close();
      process.exit(0);
    } else {
      // Start interactive REPL
      await client.startREPL();
    }
  } catch (error) {
    console.error("Error:", error);
    client.close();
    process.exit(1);
  }
}

main();
