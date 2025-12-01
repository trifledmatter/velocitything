import { Velocity, z } from "../src/index.js";

const app = new Velocity({
  port: 4433,
  certPath: "./cert.crt",
  keyPath: "./cert.key",
  verifyPeer: false,
});

// Middleware example: logging
app.use(async (req, _res, next) => {
  console.log(`${req.method} ${req.path}`);
  await next();
});

// Middleware example: add server header
app.use(async (_req, res, next) => {
  res.header("server", "velocity/1.0");
  await next();
});

// Routes
app.read("/", (req, res) => {
  res.json({
    message: "Welcome to Velocity!",
    protocol: "web",
    method: req.method,
  });
});

app.read("/hello/:name", (req, res) => {
  res.json({
    message: `Hello, ${req.path.split("/")[2] ?? "stranger"}!`,
  });
});

app.read("/text", (_req, res) => {
  res.text("This is plain text response");
});

app.read("/html", (_req, res) => {
  res.html(`
    <!DOCTYPE html>
    <html>
      <head><title>Velocity</title></head>
      <body>
        <h1>Velocity Server</h1>
        <p>This page is served over web:// protocol!</p>
      </body>
    </html>
  `);
});

// Zod schema for user creation
const CreateUserSchema = z.object({
  name: z.string().min(1),
  email: z.string().email(),
  age: z.number().int().min(0).optional(),
});

// WRITE endpoint with Zod validation
app.write("/users", async (req, res) => {
  const result = await req.validate(CreateUserSchema);

  if (!result.success) {
    res.validationError(result.error);
    return;
  }

  res.status("created").json({
    id: Math.floor(Math.random() * 1000),
    ...result.data,
    created: true,
  });
});

// Alternative using parse (throws on error)
app.write("/users/strict", async (req, res) => {
  try {
    const data = await req.parse(CreateUserSchema);
    res.status("created").json({
      id: Math.floor(Math.random() * 1000),
      ...data,
      created: true,
    });
  } catch (error) {
    if (error instanceof z.ZodError) {
      res.validationError(error);
    } else {
      res.status("bad_request").json({ error: "Invalid request" });
    }
  }
});

// MODIFY endpoint
const UpdateUserSchema = z.object({
  name: z.string().min(1).optional(),
  email: z.string().email().optional(),
  age: z.number().int().min(0).optional(),
});

app.modify("/users/:id", async (req, res) => {
  const userId = req.path.split("/")[2];
  const result = await req.validate(UpdateUserSchema);

  if (!result.success) {
    res.validationError(result.error);
    return;
  }

  res.json({
    id: userId,
    ...result.data,
    modified: true,
  });
});

app.delete("/users/:id", (_req, res) => {
  res.status("no_content").end();
});

app.probe("/api", (_req, res) => {
  res.header("allow", "READ, WRITE, MODIFY, DELETE").json({
    methods: ["READ", "WRITE", "MODIFY", "DELETE"],
    version: "1.0",
  });
});

app.listen(() => {
  console.log("Server is ready to accept connections!");
  console.log("Try connecting with the client");
});
