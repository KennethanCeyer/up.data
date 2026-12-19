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
const siteSnippetsPath = path.join(websiteDir, "src", "data", "site_snippets.upx");
const WRITE_MODE = process.argv.includes("--write");
const STRUCTURE_ONLY = process.argv.includes("--structure-only");
const CONCURRENCY = Number(
  process.env.DOC_VERIFY_CONCURRENCY || Math.max(4, Math.min(8, os.cpus().length || 4))
);

const BANNED_NON_MONO_HEX = [
  "#38bdf8",
  "#0284c7",
  "#059669",
  "#7c3aed",
  "#d97706",
  "#34d399",
  "#fbbf24",
  "#c084fc"
];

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

function walkFiles(dir, exts) {
  const out = [];
  if (!fs.existsSync(dir)) return out;
  for (const ent of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, ent.name);
    if (ent.isDirectory()) {
      out.push(...walkFiles(full, exts));
    } else if (exts.some((ext) => ent.name.endsWith(ext))) {
      out.push(full);
    }
  }
  return out;
}

async function ensureSsrEmitted() {
  const docsJs = path.join(ssrDir, "data", "docs.js");
  const siteJs = path.join(ssrDir, "data", "site_snippets.js");
  const refJs = path.join(ssrDir, "data", "reference.js");
  if (!fs.existsSync(docsJs) || !fs.existsSync(siteJs) || !fs.existsSync(refJs) || WRITE_MODE) {
    const bin = resolveUptrans();
    await execFileAsync(bin, ["emit-js", "src", "-o", ".ssr", "--no-check"], { cwd: websiteDir });
  }
  const stamp = `?t=${Date.now()}`;
  const [docsMod, siteMod, refMod] = await Promise.all([
    import(`${pathToFileURL(docsJs).href}${stamp}`),
    import(`${pathToFileURL(siteJs).href}${stamp}`),
    import(`${pathToFileURL(refJs).href}${stamp}`)
  ]);
  return { docsMod, siteMod, refMod };
}

function normalizeOut(s) {
  return String(s || "")
    .replace(/\r\n/g, "\n")
    .trimEnd();
}

function escapeTemplateLiteral(s) {
  return s.replaceAll("\\", "\\\\").replaceAll("`", "\\`").replaceAll("${", "\\${");
}

function extractMarkdownUpBlocks(filePath) {
  const text = fs.readFileSync(filePath, "utf8");
  const rel = path.relative(repoRoot, filePath);
  const blocks = [];
  const re = /```up\r?\n([\s\S]*?)```/g;
  let idx = 0;
  for (const m of text.matchAll(re)) {
    blocks.push({
      id: `md_${rel.replace(/[^a-zA-Z0-9_]/g, "_")}_${idx}`,
      sourceKind: "markdown",
      slug: rel,
      codeTitle: `${rel}#block-${idx + 1}`,
      code: m[1].trim(),
      expectedOutput: null
    });
    idx += 1;
  }
  return blocks;
}

function verifyMonochromePalette(errors) {
  const targets = [
    ...walkFiles(path.join(websiteDir, "src"), [".upx", ".css"]),
    ...walkFiles(path.join(websiteDir, "public", "assets"), [".svg"]),
    ...walkFiles(path.join(repoRoot, "docs", "assets"), [".svg"]),
    ...walkFiles(path.join(websiteDir, "dist"), [".html", ".js", ".css", ".svg"]),
    path.join(repoRoot, "benchmarks", "gen_charts.mjs")
  ];
  for (const file of targets) {
    if (!fs.existsSync(file)) continue;
    const text = fs.readFileSync(file, "utf8").toLowerCase();
    for (const hex of BANNED_NON_MONO_HEX) {
      if (text.includes(hex)) {
        errors.push(`Non-monochrome hex ${hex} found in ${path.relative(repoRoot, file)}`);
      }
    }
    if (file.endsWith(".html") && text.includes('class="chart-img"')) {
      errors.push(`Static chart-img still rendered in ${path.relative(repoRoot, file)}`);
    }
  }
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

function updateDocOutputsInSourceFiles(updates) {
  const files = fs
    .readdirSync(docsDataDir)
    .filter((f) => f.endsWith(".upx"))
    .map((f) => path.join(docsDataDir, f));

  for (const file of files) {
    let text = fs.readFileSync(file, "utf8");
    let changed = false;
    for (const u of updates) {
      const titleToken = `codeTitle: "${u.codeTitle}"`;
      const pos = text.indexOf(titleToken);
      if (pos < 0) continue;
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

function updateSiteOutputsInSourceFile(updates) {
  if (!fs.existsSync(siteSnippetsPath) || updates.length === 0) return;
  let text = fs.readFileSync(siteSnippetsPath, "utf8");
  let changed = false;
  for (const u of updates) {
    const idToken = `id: "${u.siteId}"`;
    const pos = text.indexOf(idToken);
    if (pos < 0) continue;
    const tail = text.slice(pos);
    const nextEntryRel = tail.search(/\n(?:export const |\s{4}\{\s*\n\s+id:)/);
    const searchWindow = nextEntryRel > 0 ? tail.slice(0, nextEntryRel) : tail;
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
    fs.writeFileSync(siteSnippetsPath, text, "utf8");
    console.log(`[verify-doc-snippets] updated outputs in ${path.relative(websiteDir, siteSnippetsPath)}`);
  }
}

async function main() {
  const { docsMod, siteMod, refMod } = await ensureSsrEmitted();
  const chapters = docsMod.DOC_CHAPTERS || [];
  const siteSnippets = siteMod.ALL_SITE_SNIPPETS || [];
  const validSlugs = new Set(chapters.map((c) => c.slug));
  const structuralErrors = [];
  const snippets = [];

  verifyMonochromePalette(structuralErrors);

  // 1. Validate Docs chapters + extract 100% of `.up` doc snippets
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
            id: `doc_${ch.slug}_${sec.id}_${i}`,
            sourceKind: "docs",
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

  // 2. Extract 100% of website site_snippets.upx (Home, Benchmarks, Workspace, Reference)
  if (siteSnippets.length < 4) {
    structuralErrors.push(`Expected >= 4 site snippets in site_snippets.upx, found ${siteSnippets.length}`);
  }
  for (const sn of siteSnippets) {
    snippets.push({
      id: `site_${sn.id}`,
      siteId: sn.id,
      sourceKind: "site",
      slug: "site_snippets",
      codeTitle: sn.title || `${sn.id}.up`,
      code: sn.code,
      expectedOutput: sn.output
    });
  }

  // 3. Extract 100% of ```up blocks from README.md and docs/**/*.md (excluding auto-generated declaration-only REFERENCE.md, whose declaration fences are validated separately)
  const mdFiles = [
    path.join(repoRoot, "README.md"),
    ...walkFiles(path.join(repoRoot, "docs"), [".md"]),
    path.join(repoRoot, "benchmarks", "README.md")
  ].filter((f) => fs.existsSync(f));

  let refDeclCount = 0;
  for (const mdFile of mdFiles) {
    const rel = path.relative(repoRoot, mdFile);
    if (rel === path.join("docs", "REFERENCE.md")) {
      const refBlocks = extractMarkdownUpBlocks(mdFile);
      refDeclCount = refBlocks.length;
      const expectedSyms = Number(refMod.REFERENCE_STATS?.totalSymbols || 0);
      if (refDeclCount !== expectedSyms) {
        structuralErrors.push(
          `docs/REFERENCE.md declaration block count (${refDeclCount}) != REFERENCE_STATS.totalSymbols (${expectedSyms})`
        );
      }
      continue;
    }
    const blocks = extractMarkdownUpBlocks(mdFile);
    snippets.push(...blocks);
  }

  // 4. Extract 100% of standalone examples/*.up files
  const exampleFiles = walkFiles(path.join(repoRoot, "examples"), [".up"]).filter(
    (f) => !path.basename(f).startsWith("_doc_verify_")
  );
  for (const exFile of exampleFiles) {
    const rel = path.relative(repoRoot, exFile);
    snippets.push({
      id: `ex_${rel.replace(/[^a-zA-Z0-9_]/g, "_")}`,
      sourceKind: "example",
      slug: rel,
      codeTitle: rel,
      code: fs.readFileSync(exFile, "utf8"),
      expectedOutput: null
    });
  }

  if (structuralErrors.length > 0) {
    console.error("[verify-doc-snippets] Structural / monochrome errors:");
    for (const e of structuralErrors) console.error("  - " + e);
    process.exit(1);
  }

  if (STRUCTURE_ONLY) {
    const missingOutputs = snippets.filter(
      (sn) =>
        (sn.sourceKind === "docs" || sn.sourceKind === "site") &&
        (!sn.expectedOutput || sn.expectedOutput.includes("__VERIFY__"))
    );
    if (missingOutputs.length > 0) {
      console.error(`[verify-doc-snippets] FAILED: ${missingOutputs.length} snippet(s) missing verified outputs.`);
      for (const m of missingOutputs) console.error(`  - ${m.slug}/${m.codeTitle}`);
      process.exit(1);
    }
    console.log(
      `[verify-doc-snippets] Structure & Monochrome OK: ${chapters.length} chapters, ${snippets.length} runnable up snippets (${refDeclCount} REFERENCE.md API declarations synced), 0 skipped, 0 banned rainbow colors.`
    );
    return;
  }

  console.log(
    `[verify-doc-snippets] Executing 100% of ${snippets.length} runnable up.data snippets across website docs, site pages, README.md, docs/**/*.md, and examples/*.up (0 skipped, concurrency=${CONCURRENCY})...`
  );

  const results = await runPool(snippets, CONCURRENCY, async (sn) => {
    const res = await runUpSnippet(sn.id, sn.code);
    return { ...sn, ...res };
  });

  const failures = [];
  const docUpdates = [];
  const siteUpdates = [];

  for (const r of results) {
    if (!r.ok) {
      failures.push(`[${r.sourceKind}] ${r.slug}/${r.codeTitle}: execution failed:\n${r.stderr}`);
      continue;
    }
    if (!r.stdout || r.stdout.length === 0) {
      failures.push(`[${r.sourceKind}] ${r.slug}/${r.codeTitle}: produced empty stdout`);
      continue;
    }
    if (/-92233720\d{8,}/.test(r.stdout)) {
      failures.push(
        `[${r.sourceKind}] ${r.slug}/${r.codeTitle}: stdout contains raw NaN-boxed handle: ${r.stdout}`
      );
      continue;
    }
    if (r.sourceKind === "docs" || r.sourceKind === "site") {
      const exp = normalizeOut(r.expectedOutput);
      if (WRITE_MODE) {
        if (r.sourceKind === "docs") {
          docUpdates.push({ slug: r.slug, codeTitle: r.codeTitle, actual: r.stdout });
        } else {
          siteUpdates.push({ siteId: r.siteId, codeTitle: r.codeTitle, actual: r.stdout });
        }
      } else if (exp !== r.stdout) {
        failures.push(
          `[${r.sourceKind}] ${r.slug}/${r.codeTitle}: output mismatch!\n--- expected ---\n${exp}\n--- actual ---\n${r.stdout}`
        );
      }
    }
  }

  if (failures.length > 0) {
    console.error(`[verify-doc-snippets] FAILED (${failures.length} of ${results.length} snippet(s)):`);
    for (const f of failures) console.error("\n" + f);
    process.exit(1);
  }

  if (WRITE_MODE) {
    updateDocOutputsInSourceFiles(docUpdates);
    updateSiteOutputsInSourceFile(siteUpdates);
    console.log(
      `[verify-doc-snippets] Wrote verified up 0.4.2 outputs for ${docUpdates.length} doc + ${siteUpdates.length} site snippets (total ${results.length}/${results.length} executed, 0 skipped).`
    );
  } else {
    const counts = results.reduce((acc, r) => {
      acc[r.sourceKind] = (acc[r.sourceKind] || 0) + 1;
      return acc;
    }, {});
    console.log(
      `[verify-doc-snippets] OK: ${results.length}/${results.length} runnable up.data snippets passed with exit code 0 & 100% output parity (0 skipped) — docs=${counts.docs || 0}, site=${counts.site || 0}, markdown=${counts.markdown || 0}, examples=${counts.example || 0}; plus ${refDeclCount} REFERENCE.md API declarations verified.`
    );
  }
}

main().catch((err) => {
  console.error("[verify-doc-snippets] fatal:", err);
  process.exit(1);
});
