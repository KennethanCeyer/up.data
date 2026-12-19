import { execFile } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);

const websiteDir = path.resolve(path.dirname(new URL(import.meta.url).pathname), "..");
const repoRoot = path.resolve(websiteDir, "..");
const ssrDir = path.join(websiteDir, ".ssr");
const docsDataDir = path.join(websiteDir, "src", "data", "docs");
const WRITE_MODE = process.argv.includes("--write");
const STRUCTURE_ONLY = process.argv.includes("--structure-only");
const CONCURRENCY = Number(process.env.DOC_VERIFY_CONCURRENCY || 4);

function isExecutable(p) {
  try {
    fs.accessSync(p, fs.constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

function resolveUptrans() {
  const candidates = [
    process.env.UPTRANS_BIN,
    process.env.UPX_BIN,
    path.join(os.homedir(), ".local/bin/uptrans"),
    path.join(websiteDir, ".cache/uptrans"),
    "/usr/local/bin/uptrans"
  ].filter(Boolean);
  for (const c of candidates) {
    if (isExecutable(c)) return c;
  }
  throw new Error("uptrans binary not found — run `npm run build` first or set UPTRANS_BIN");
}

async function ensureSsrEmitted() {
  const docsJs = path.join(ssrDir, "data", "docs.js");
  if (!fs.existsSync(docsJs) || WRITE_MODE) {
    const bin = resolveUptrans();
    await execFileAsync(bin, ["emit-js", "src", "-o", ".ssr", "--no-check"], { cwd: websiteDir });
  }
  return import(`${pathToFileURL(docsJs).href}?t=${Date.now()}`);
}

function normalizeOut(s) {
  return String(s || "")
    .replace(/\r\n/g, "\n")
    .trimEnd();
}

function escapeTemplateLiteral(s) {
  return s.replaceAll("\\", "\\\\").replaceAll("`", "\\`").replaceAll("${", "\\${");
}

async function runUpSnippet(id, code) {
  const rewritten = code.replace(/\bfrom\s+up\.data\b/g, "from mod");
  const tmpFile = path.join(repoRoot, "examples", `_doc_verify_${id.replace(/[^a-zA-Z0-9_]/g, "_")}.up`);
  fs.writeFileSync(tmpFile, rewritten, "utf8");
  try {
    const { stdout, stderr } = await execFileAsync("up", ["run", tmpFile], {
      cwd: repoRoot,
      timeout: 60000,
      maxBuffer: 4 * 1024 * 1024
    });
    return { ok: true, stdout: normalizeOut(stdout), stderr: normalizeOut(stderr) };
  } catch (err) {
    return {
      ok: false,
      stdout: normalizeOut(err.stdout),
      stderr: normalizeOut(err.stderr || err.message)
    };
  } finally {
    try {
      fs.rmSync(tmpFile, { force: true });
    } catch {}
  }
}

async function runPool(items, limit, worker) {
  const results = new Array(items.length);
  let nextIdx = 0;
  async function loop() {
    while (true) {
      const idx = nextIdx++;
      if (idx >= items.length) break;
      results[idx] = await worker(items[idx], idx);
    }
  }
  const workers = [];
  for (let i = 0; i < Math.min(limit, items.length); i++) workers.push(loop());
  await Promise.all(workers);
  return results;
}

function updateOutputsInSourceFiles(updates) {
  const files = fs
    .readdirSync(docsDataDir)
    .filter((f) => f.endsWith(".upx"))
    .map((f) => path.join(docsDataDir, f));

  for (const file of files) {
    let text = fs.readFileSync(file, "utf8");
    let changed = false;
    for (const u of updates) {
      // Match codeTitle: "<title>" ... output: ... within the same section
      const titleToken = `codeTitle: "${u.codeTitle}"`;
      const pos = text.indexOf(titleToken);
      if (pos < 0) continue;
      // Find the next `output:` after this codeTitle before the next `id:` or `slug:`
      const tail = text.slice(pos);
      const nextSecRel = tail.search(/\n\s{8,12}(?:\{\s*\n\s+id:|slug:)/);
      const searchWindow = nextSecRel > 0 ? tail.slice(0, nextSecRel) : tail;
      const outMatch = searchWindow.match(/output:\s*(?:"(?:[^"\\]|\\.)*"|`(?:[^`\\]|\\.)*`)/s);
      if (!outMatch) continue;
      const absStart = pos + outMatch.index;
      const absEnd = absStart + outMatch[0].length;
      const replacement = `output: \`${escapeTemplateLiteral(u.actual)}\``;
      if (text.slice(absStart, absEnd) !== replacement) {
        text = text.slice(0, absStart) + replacement + text.slice(absEnd);
        changed = true;
      }
    }
    if (changed) {
      fs.writeFileSync(file, text, "utf8");
      console.log(`[verify-doc-snippets] updated outputs in ${path.relative(websiteDir, file)}`);
    }
  }
}

async function main() {
  const docsMod = await ensureSsrEmitted();
  const chapters = docsMod.DOC_CHAPTERS || [];
  const validSlugs = new Set(chapters.map((c) => c.slug));
  const structuralErrors = [];
  const snippets = [];

  if (chapters.length < 18) {
    structuralErrors.push(`Expected >= 18 chapters, found ${chapters.length}`);
  }

  for (const ch of chapters) {
    let upCount = 0;
    let hasTable = false;
    let hasCallout = false;

    if (!ch.liveRunner) {
      structuralErrors.push(`${ch.slug}: missing liveRunner`);
    }
    if (!Array.isArray(ch.related) || ch.related.length < 2) {
      structuralErrors.push(`${ch.slug}: expected >= 2 related chapter links`);
    } else {
      for (const rel of ch.related) {
        if (!validSlugs.has(rel)) {
          structuralErrors.push(`${ch.slug}: invalid related slug "${rel}"`);
        }
      }
    }

    for (const sec of ch.sections || []) {
      if (sec.table) hasTable = true;
      if (sec.callout) hasCallout = true;
      const items = [];
      if (sec.code) items.push(sec);
      if (Array.isArray(sec.examples)) items.push(...sec.examples);

      for (let i = 0; i < items.length; i++) {
        const it = items[i];
        if ((it.codeLang || "up") === "up") {
          upCount += 1;
          snippets.push({
            id: `${ch.slug}_${sec.id}_${i}`,
            slug: ch.slug,
            sectionId: sec.id,
            codeTitle: it.codeTitle || `${ch.slug}_${sec.id}.up`,
            code: it.code,
            expectedOutput: it.output
          });
        }
      }
    }

    if (upCount < 2) {
      structuralErrors.push(`${ch.slug}: expected >= 2 executable up snippets, found ${upCount}`);
    }
    if (!hasTable) {
      structuralErrors.push(`${ch.slug}: missing comparison/reference table`);
    }
    if (!hasCallout) {
      structuralErrors.push(`${ch.slug}: missing callout (pitfalls/mental model)`);
    }
  }

  if (structuralErrors.length > 0) {
    console.error("[verify-doc-snippets] Structural errors:");
    for (const e of structuralErrors) console.error("  - " + e);
    process.exit(1);
  }

  if (STRUCTURE_ONLY) {
    const missingOutputs = snippets.filter((sn) => !sn.expectedOutput || sn.expectedOutput.includes("__VERIFY__"));
    if (missingOutputs.length > 0) {
      console.error(`[verify-doc-snippets] FAILED: ${missingOutputs.length} snippet(s) missing verified outputs.`);
      process.exit(1);
    }
    console.log(
      `[verify-doc-snippets] Structure OK: ${chapters.length} chapters, ${snippets.length} up.data snippets with verified outputs, liveRunner, tables, callouts, and related links.`
    );
    return;
  }

  console.log(
    `[verify-doc-snippets] Verified structure of ${chapters.length} chapters; running ${snippets.length} real up.data snippets (concurrency=${CONCURRENCY})...`
  );

  const results = await runPool(snippets, CONCURRENCY, async (sn) => {
    const res = await runUpSnippet(sn.id, sn.code);
    return { ...sn, ...res };
  });

  const failures = [];
  const updates = [];

  for (const r of results) {
    if (!r.ok) {
      failures.push(`${r.slug}/${r.codeTitle}: execution failed:\n${r.stderr}`);
      continue;
    }
    if (!r.stdout || r.stdout.length === 0) {
      failures.push(`${r.slug}/${r.codeTitle}: produced empty stdout`);
      continue;
    }
    if (/-92233720\d{8,}/.test(r.stdout)) {
      failures.push(`${r.slug}/${r.codeTitle}: stdout contains raw NaN-boxed handle (format lists with lazyJoinNames): ${r.stdout}`);
      continue;
    }
    const exp = normalizeOut(r.expectedOutput);
    if (WRITE_MODE) {
      updates.push({ slug: r.slug, codeTitle: r.codeTitle, actual: r.stdout });
    } else if (exp !== r.stdout) {
      failures.push(
        `${r.slug}/${r.codeTitle}: output mismatch!\n--- expected ---\n${exp}\n--- actual ---\n${r.stdout}`
      );
    }
  }

  if (failures.length > 0) {
    console.error(`[verify-doc-snippets] FAILED (${failures.length} snippet(s)):`);
    for (const f of failures) console.error("\n" + f);
    process.exit(1);
  }

  if (WRITE_MODE) {
    updateOutputsInSourceFiles(updates);
    console.log(
      `[verify-doc-snippets] Wrote verified up 0.4.2 outputs for ${updates.length} snippets across ${chapters.length} chapters.`
    );
  } else {
    console.log(
      `[verify-doc-snippets] OK: ${chapters.length} chapters, ${results.length}/${results.length} real up.data snippets compiled and matched verified stdout 100%.`
    );
  }
}

main().catch((err) => {
  console.error("[verify-doc-snippets] fatal:", err);
  process.exit(1);
});
