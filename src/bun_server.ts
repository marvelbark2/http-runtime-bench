
// server.ts
import cluster from "node:cluster";
import os from "node:os";

const PORT = 8081;
const CPU_COUNT = os.cpus().length;

if (cluster.isPrimary) {
  console.log(`Master ${process.pid} starting...`);

  for (let i = 0; i < CPU_COUNT; i++) {
    cluster.fork();
  }

  cluster.on("exit", (worker) => {
    console.log(`Worker ${worker.process.pid} died, restarting...`);
    cluster.fork();
  });
} else {
  const body = JSON.stringify({ message: "Hello, World!" });
  const headers = {
    "content-type": "application/json; charset=utf-8",
    server: "bun",
  };

  Bun.serve({
    port: PORT,
    reusePort: true,
    fetch() {
      return new Response(body, { headers });
    },
  });

  console.log(`Worker ${process.pid} listening on ${PORT}`);
}

