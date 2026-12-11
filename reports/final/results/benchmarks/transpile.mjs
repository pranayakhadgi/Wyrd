// Transpile (no type-check) one critical-path.ts from a worktree into a standalone ESM file.
import ts from "/tmp/wt-5b34497/node_modules/typescript/lib/typescript.js";
import { readFileSync, writeFileSync } from "node:fs";
const [src, dst] = process.argv.slice(2);
const out = ts.transpileModule(readFileSync(src, "utf8"), { compilerOptions: { module: ts.ModuleKind.ES2022, target: ts.ScriptTarget.ES2022 } });
writeFileSync(dst, out.outputText);
