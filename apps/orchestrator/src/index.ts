import { app } from "./app.js";

const PORT = process.env["ORCHESTRATOR_PORT"] ?? 3000;

app.listen(PORT, () => {
  console.log(`orchestrator listening on http://localhost:${PORT}`);
});
