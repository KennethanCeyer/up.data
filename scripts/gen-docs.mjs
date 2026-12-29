#!/usr/bin/env node
/**
 * Automated docstring extractor and 100% coverage checker for up.data.
 *
 * Parses all `src/*.up` modules and generates:
 *   - docs/REFERENCE.md
 *   - website/src/data/reference.upx
 *
 * Usage:
 *   node scripts/gen-docs.mjs          # regenerate docs and verify 100% coverage
 *   node scripts/gen-docs.mjs --check  # fail if any symbol lacks a docstring or outputs drift
 */
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const srcDir = path.join(repoRoot, "src");
const refMdPath = path.join(repoRoot, "docs", "REFERENCE.md");
const refUpxPath = path.join(repoRoot, "website", "src", "data", "reference.upx");
const checkMode = process.argv.includes("--check");

const MODULE_META = [
  {
    "id": "mod",
    "file": "mod.up",
    "title": "Package Entry Point",
    "summary": "Unified re-export of all up.data subsystems and package version metadata."
  },
  {
    "id": "series-core",
    "file": "series/core.up",
    "title": "Series Core & Typed Accessors",
    "summary": "Columnar Series container, dtype tags (f64, i64, str, bool, date, timestamp, duration), null masks, and constructors."
  },
  {
    "id": "series-sort",
    "file": "series/sort.up",
    "title": "Series Gather, Radix Sort & Uniqueness",
    "summary": "Parallel gather kernels, O(n) LSD radix sort, dictionary counting sort, argsort, unique, valueCounts, and membership."
  },
  {
    "id": "series-numeric",
    "file": "series/numeric.up",
    "title": "Series Numeric & Statistical Ops",
    "summary": "Vectorized arithmetic, descriptive stats, quantiles, ranking, scaling, binning, comparisons, and functional maps."
  },
  {
    "id": "series-string",
    "file": "series/string.up",
    "title": "Series String & Regex Ops",
    "summary": "Case/trim/slice transforms, substring predicates, regex extract/replace/match, and delimiter splitting."
  },
  {
    "id": "series-datetime",
    "file": "series/datetime.up",
    "title": "Series Date, Timestamp & Duration",
    "summary": "Native calendar Date, tz-aware UTC/offset Timestamp, and Duration Series with ISO-8601 parsing, calendar accessors, and truncation."
  },
  {
    "id": "series-rolling",
    "file": "series/rolling.up",
    "title": "Series Rolling, EWMA & Null Fills",
    "summary": "Parallel O(n) rolling mean/sum/std/min/max/quantile, EWMA, expanding/cumulative ops, and unified fillNull strategies."
  },
  {
    "id": "df-core",
    "file": "df/core.up",
    "title": "DataFrame Core & DataRow",
    "summary": "Columnar DataFrame container, zero-copy DataRow upquery views, single-spawn multi-column gather, joins, and parallel reductions."
  },
  {
    "id": "df-sort-filter",
    "file": "df/sort_filter.up",
    "title": "DataFrame Filter, Sort & Null Cleaning",
    "summary": "Parallel numeric/string filtering, bucket+radix multi-key sorting, sampling, deduplication, and fillNull/dropNulls."
  },
  {
    "id": "df-reshape",
    "file": "df/reshape.up",
    "title": "DataFrame Reshape & Fluent I/O",
    "summary": "Vertical/horizontal concat, melt/unpivot, pivot/crosstab, explode, Markdown/HTML, and fluent CSV/JSON/UPDF/Parquet/Arrow I/O."
  },
  {
    "id": "df-window",
    "file": "df/window.up",
    "title": "DataFrame Window Functions & Resampling",
    "summary": "Partitioned & ordered WindowSpec (`over()`) for rowNumber/rank/denseRank/lag/lead/cum/rolling/ewm plus time-series groupByDynamic/resample."
  },
  {
    "id": "query",
    "file": "query.up",
    "title": "Declarative Query & Eval Engine",
    "summary": "Vectorized Pandas-style boolean query filtering (`df.query`), computed column expressions (`df.assignExpr`), and multi-statement scripts (`df.eval`)."
  },
  {
    "id": "groupby",
    "file": "groupby.up",
    "title": "GroupBy Aggregations",
    "summary": "Hash-partitioned group aggregations (count, sum, mean, min, max, std, median, multi-metric, and transforms)."
  },
  {
    "id": "join",
    "file": "join.up",
    "title": "Relational Multi-Key & As-Of Joins",
    "summary": "Single- and multi-key inner, left, right, full outer, semi, anti, and cross joins plus partitioned as-of joins with tolerance."
  },
  {
    "id": "codec-schema",
    "file": "codec/schema.up",
    "title": "Shared Schema Inference & Delimited Writer",
    "summary": "Shared type inference, auto-promotion diagnostics, UTF-8 sanitization, BOM stripping, and RFC 4180 CSV/TSV formatting."
  },
  {
    "id": "codec-csv-rfc4180",
    "file": "codec/csv_rfc4180.up",
    "title": "RFC 4180 Fallback & Streaming Readers",
    "summary": "Quoted/multiline CSV parser plus bounded-memory streaming chunked CSV/JSONL readers with scan-level predicate pushdown."
  },
  {
    "id": "codec-csv-swar",
    "file": "codec/csv_swar.up",
    "title": "64-Bit SWAR Parallel CSV/TSV Engine",
    "summary": "Multi-threaded parallel range I/O and zero-copy 64-bit SWAR byte-slice CSV/TSV parsing with column projection pushdown."
  },
  {
    "id": "codec-structured",
    "file": "codec/structured.up",
    "title": "JSON, JSONL, TOML, YAML & XLSX Codecs",
    "summary": "Structured document and spreadsheet codecs with BOM stripping, malformed-line tolerance, and ZIP magic guards."
  },
  {
    "id": "codec-updf",
    "file": "codec/updf.up",
    "title": "UPDF Binary Columnar Codec",
    "summary": "Parallel row-group striped LZ4 + xxhash64 `.updf` v3/v2 containers with temporal types, projection pushdown, and v1 compatibility."
  },
  {
    "id": "codec-parquet-thrift",
    "file": "codec/parquet_thrift.up",
    "title": "Parquet Thrift Compact & RLE Codec",
    "summary": "Apache Thrift Compact Protocol wire encoder/decoder, RLE/BitPacked hybrid codec, and Snappy/Zstd/Gzip page compression."
  },
  {
    "id": "codec-parquet",
    "file": "codec/parquet.up",
    "title": "Apache Parquet Reader & Writer",
    "summary": "Interoperable Apache Parquet v1/v2 reader & writer (Uncompressed/Snappy/Gzip/Zstd, PLAIN/RLE_DICTIONARY, column pruning)."
  },
  {
    "id": "codec-arrow",
    "file": "codec/arrow.up",
    "title": "Apache Arrow IPC Reader & Writer",
    "summary": "Interoperable Apache Arrow IPC File Format (.arrow / .feather v2) FlatBuffers reader & writer with Utf8/LargeUtf8/Utf8View and pruning."
  },
  {
    "id": "lazy-plan",
    "file": "lazy/plan.up",
    "title": "LazyFrame Query Optimizer",
    "summary": "Deferred query planner with Predicate Pushdown, Projection Pushdown, Common Subplan Elimination (CSE), explain(), and telemetry."
  },
  {
    "id": "lazy-partitioned",
    "file": "lazy/partitioned.up",
    "title": "PartitionedFrame Parallel Shards",
    "summary": "Dask-style shard-partitioned DataFrames executing map-reduce filters, sums, and GroupBy aggregations in parallel via upflow."
  },
  {
    "id": "terminal",
    "file": "terminal.up",
    "title": "Terminal & upnote Display",
    "summary": "UTF-8/CJK width-aligned Unicode box-drawing terminal table renderer and upnote structured MIME serializer."
  }
];

function parseDocLines(rawLines) {
  const lines = rawLines.map((l) => l.replace(/^\s*## ?/, ""));
  const summaryParts = [];
  const params = [];
  let returns = "";
  const exampleLines = [];
  let inExample = false;

  for (const line of lines) {
    const trimmed = line.trim();
    if (inExample) {
      exampleLines.push(line.replace(/^  /, ""));
      continue;
    }
    if (trimmed === "Example:" || trimmed === "Examples:") {
      inExample = true;
      continue;
    }
    if (trimmed.startsWith("@param ")) {
      const rest = trimmed.slice(7).trim();
      const sp = rest.indexOf(" ");
      if (sp > 0) {
        params.push({ name: rest.slice(0, sp), desc: rest.slice(sp + 1).trim() });
      } else {
        params.push({ name: rest, desc: "" });
      }
      continue;
    }
    if (trimmed.startsWith("@return ")) {
      returns = trimmed.slice(8).trim();
      continue;
    }
    if (trimmed.length > 0) {
      summaryParts.push(trimmed);
    }
  }

  return {
    summary: summaryParts.join(" "),
    params,
    returns,
    example: exampleLines.join("\n").trim()
  };
}

function parseFuncHeader(raw, isMethod) {
  const prefix = isMethod ? /^\s+(?:pub\s+)?func\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(/ : /^(?:pub\s+)?func\s+((?:\[*[A-Za-z_][A-Za-z0-9_]*\]*\.)?[A-Za-z_][A-Za-z0-9_.]*)\s*\(/;
  const m = raw.match(prefix);
  if (!m) return null;
  const name = m[1];
  const openIdx = raw.indexOf("(", m.index + m[0].length - 1);
  let depth = 0;
  let closeIdx = -1;
  for (let k = openIdx; k < raw.length; k++) {
    if (raw[k] === "(") depth += 1;
    else if (raw[k] === ")") {
      depth -= 1;
      if (depth === 0) {
        closeIdx = k;
        break;
      }
    }
  }
  if (closeIdx < 0) return null;
  const paramStr = raw.slice(openIdx + 1, closeIdx).trim();
  const rest = raw.slice(closeIdx + 1);
  const retMatch = rest.match(/^\s*->\s*([^{=]+)/);
  const retType = retMatch ? retMatch[1].trim() : null;
  return { name, paramStr, retType };
}

function parseModule(meta) {
  const filePath = path.join(srcDir, meta.file);
  const text = fs.readFileSync(filePath, "utf8");
  const lines = text.split(/\r?\n/);

  const symbols = [];
  const missing = [];
  let docBuffer = [];
  let currentClass = null;
  let braceDepth = 0;

  for (let i = 0; i < lines.length; i++) {
    const raw = lines[i];
    const trimmed = raw.trim();
    const lineNum = i + 1;

    if (trimmed.startsWith("##")) {
      docBuffer.push(raw);
      continue;
    }

    if (trimmed === "" || trimmed.startsWith("#")) {
      if (trimmed === "") {
        docBuffer = [];
      }
      continue;
    }

    // Top-level declarations (braceDepth === 0)
    if (braceDepth === 0) {
      const classMatch = raw.match(/^(?:pub\s+)?(class|struct|enum)\s+([A-Za-z_][A-Za-z0-9_]*)\b/);
      if (classMatch) {
        const kind = classMatch[1];
        const name = classMatch[2];
        const hasDoc = docBuffer.length > 0;
        const parsed = parseDocLines(docBuffer);
        if (!hasDoc || !parsed.summary) {
          missing.push(`${meta.file}:${lineNum} ${kind} ${name}`);
        }
        const sym = {
          id: `${meta.id}-${name.toLowerCase()}`,
          module: meta.id,
          moduleTitle: meta.title,
          file: `src/${meta.file}`,
          line: lineNum,
          kind,
          name,
          signature: `${kind} ${name}`,
          summary: parsed.summary,
          params: parsed.params,
          returns: parsed.returns,
          example: parsed.example,
          fields: [],
          methods: []
        };
        symbols.push(sym);
        currentClass = sym;
        docBuffer = [];
      } else {
        const constMatch = raw.match(/^(?:pub\s+)?const\s+([A-Za-z_][A-Za-z0-9_]*)\s*:\s*([^=]+)=\s*(.+)$/);
        if (constMatch) {
          const name = constMatch[1];
          const typeName = constMatch[2].trim();
          const val = constMatch[3].trim();
          const hasDoc = docBuffer.length > 0;
          const parsed = parseDocLines(docBuffer);
          if (!hasDoc || !parsed.summary) {
            missing.push(`${meta.file}:${lineNum} const ${name}`);
          }
          symbols.push({
            id: `${meta.id}-${name.toLowerCase()}`,
            module: meta.id,
            moduleTitle: meta.title,
            file: `src/${meta.file}`,
            line: lineNum,
            kind: "const",
            name,
            signature: `const ${name}: ${typeName} = ${val}`,
            summary: parsed.summary,
            params: parsed.params,
            returns: parsed.returns,
            example: parsed.example
          });
          docBuffer = [];
        } else {
          const funcMatch = parseFuncHeader(raw, false);
          if (funcMatch) {
            const name = funcMatch.name;
            const paramStr = funcMatch.paramStr;
            const retType = funcMatch.retType ? funcMatch.retType : "nil";
            const isReceiver = name.includes(".");
            const hasDoc = docBuffer.length > 0;
            const parsed = parseDocLines(docBuffer);
            if (!hasDoc || !parsed.summary) {
              missing.push(`${meta.file}:${lineNum} func ${name}`);
            }
            symbols.push({
              id: `${meta.id}-${name.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "")}`,
              module: meta.id,
              moduleTitle: meta.title,
              file: `src/${meta.file}`,
              line: lineNum,
              kind: isReceiver ? "method" : "func",
              name,
              signature: `func ${name}(${paramStr}) -> ${retType}`,
              summary: parsed.summary,
              params: parsed.params,
              returns: parsed.returns,
              example: parsed.example
            });
            docBuffer = [];
          } else {
            docBuffer = [];
          }
        }
      }
    } else if (braceDepth === 1 && currentClass) {
      // Inside a class body: capture fields and methods
      const methodMatch = parseFuncHeader(raw, true);
      if (methodMatch) {
        const mName = methodMatch.name;
        const paramStr = methodMatch.paramStr;
        const retType = methodMatch.retType ? methodMatch.retType : (mName === "init" ? currentClass.name : "nil");
        const fullName = `${currentClass.name}.${mName}`;
        const hasDoc = docBuffer.length > 0;
        const parsed = parseDocLines(docBuffer);
        if (!hasDoc || !parsed.summary) {
          missing.push(`${meta.file}:${lineNum} method ${fullName}`);
        }
        const mSym = {
          id: `${meta.id}-${fullName.toLowerCase().replaceAll(".", "-")}`,
          module: meta.id,
          moduleTitle: meta.title,
          file: `src/${meta.file}`,
          line: lineNum,
          kind: "method",
          owner: currentClass.name,
          name: fullName,
          shortName: mName,
          signature: `func ${fullName}(${paramStr}) -> ${retType}`,
          summary: parsed.summary,
          params: parsed.params,
          returns: parsed.returns,
          example: parsed.example
        };
        currentClass.methods.push(mSym);
        symbols.push(mSym);
        docBuffer = [];
      } else {
        const fieldMatch = raw.match(/^\s+([A-Za-z_][A-Za-z0-9_]*)\s*:\s*([A-Za-z0-9_<>, ]+)$/);
        if (fieldMatch && !trimmed.startsWith("func ")) {
          currentClass.fields.push({ name: fieldMatch[1], type: fieldMatch[2].trim() });
        }
        docBuffer = [];
      }
    } else {
      docBuffer = [];
    }

    // Track brace depth (strip strings and comments first)
    const stripped = raw.replace(/"(?:\\.|[^"\\])*"/g, "").replace(/#.*$/, "");
    for (const ch of stripped) {
      if (ch === "{") braceDepth += 1;
      else if (ch === "}") {
        braceDepth -= 1;
        if (braceDepth <= 0) {
          braceDepth = 0;
          currentClass = null;
        }
      }
    }
  }

  return {
    ...meta,
    symbols,
    missing
  };
}

function generateMarkdown(modules, stats) {
  const out = [];
  out.push("# up.data API Reference");
  out.push("");
  out.push(
    `Complete API reference for \`up.data\` covering ${stats.totalSymbols} exported symbols across ${stats.moduleCount} modules.`
  );
  out.push("");
  out.push("## Modules");
  out.push("");
  out.push("| Module | Source | Symbols | Description |");
  out.push("| --- | --- | ---: | --- |");
  for (const m of modules) {
    out.push(`| [${m.title}](#${m.id}) | \`src/${m.file}\` | ${m.symbols.length} | ${m.summary} |`);
  }
  out.push("");

  for (const m of modules) {
    out.push(`<a id="${m.id}"></a>`);
    out.push(`## ${m.title}`);
    out.push("");
    out.push(m.summary);
    out.push("");
    for (const sym of m.symbols) {
      out.push(`### \`${sym.name}\``);
      out.push("");
      out.push("```up");
      out.push(sym.signature);
      out.push("```");
      out.push("");
      out.push(sym.summary);
      out.push("");
      if (sym.fields && sym.fields.length > 0) {
        out.push("Fields:");
        for (const f of sym.fields) {
          out.push(`- \`${f.name}: ${f.type}\``);
        }
        out.push("");
      }
      if (sym.params.length > 0) {
        out.push("Parameters:");
        for (const p of sym.params) {
          out.push(`- \`${p.name}\`: ${p.desc}`);
        }
        out.push("");
      }
      if (sym.returns) {
        out.push(`Returns: ${sym.returns}`);
        out.push("");
      }
      if (sym.example) {
        out.push("```up");
        out.push(sym.example);
        out.push("```");
        out.push("");
      }
    }
  }

  return out.join("\n").trimEnd() + "\n";
}

function generateUpxData(modules, stats) {
  const modSummary = modules.map((m) => ({
    id: m.id,
    file: `src/${m.file}`,
    title: m.title,
    summary: m.summary,
    count: m.symbols.length
  }));

  const items = [];
  for (const m of modules) {
    for (const s of m.symbols) {
      items.push({
        id: s.id,
        module: s.module,
        moduleTitle: s.moduleTitle,
        file: s.file,
        line: s.line,
        kind: s.kind,
        name: s.name,
        signature: s.signature,
        summary: s.summary,
        params: s.params,
        returns: s.returns,
        example: s.example,
        fields: s.fields || []
      });
    }
  }

  return [
    "// AUTO-GENERATED by scripts/gen-docs.mjs from src/**/*.up docstrings. Do not edit by hand.",
    "",
    `export const REFERENCE_STATS = ${JSON.stringify(stats, null, 4)}`,
    "",
    `export const REFERENCE_MODULES = ${JSON.stringify(modSummary, null, 4)}`,
    "",
    `export const REFERENCE_ITEMS = ${JSON.stringify(items, null, 4)}`,
    ""
  ].join("\n");
}

function walkUpFiles(dir, relPrefix = "") {
  const out = [];
  for (const ent of fs.readdirSync(dir, { withFileTypes: true })) {
    const rel = relPrefix ? `${relPrefix}/${ent.name}` : ent.name;
    const full = path.join(dir, ent.name);
    if (ent.isDirectory()) {
      out.push(...walkUpFiles(full, rel));
    } else if (ent.name.endsWith(".up")) {
      // Skip pure barrel re-export files (sub/mod.up) that declare no symbols
      if (relPrefix && ent.name === "mod.up") continue;
      out.push(rel);
    }
  }
  return out;
}

function main() {
  // Verify every .up file in src/ (recursively) is accounted for
  const actualFiles = walkUpFiles(srcDir).sort();
  const knownFiles = MODULE_META.map((m) => m.file).sort();
  for (const f of actualFiles) {
    if (!knownFiles.includes(f)) {
      console.error(`[gen-docs] error: src/${f} is not registered in MODULE_META`);
      process.exit(1);
    }
  }

  const modules = MODULE_META.map(parseModule);
  const allMissing = modules.flatMap((m) => m.missing);
  const totalSymbols = modules.reduce((acc, m) => acc + m.symbols.length, 0);
  const documentedSymbols = totalSymbols - allMissing.length;
  const coveragePct = totalSymbols === 0 ? 100 : Math.round((documentedSymbols / totalSymbols) * 1000) / 10;

  const stats = {
    moduleCount: modules.length,
    totalSymbols,
    documentedSymbols,
    coveragePct
  };

  if (allMissing.length > 0) {
    console.error(`[gen-docs] FAILED: ${allMissing.length} symbol(s) missing docstrings (${coveragePct}% coverage):`);
    for (const item of allMissing) {
      console.error(`  - ${item}`);
    }
    process.exit(1);
  }

  const mdContent = generateMarkdown(modules, stats);
  const upxContent = generateUpxData(modules, stats);

  if (checkMode) {
    let drift = false;
    if (!fs.existsSync(refMdPath) || fs.readFileSync(refMdPath, "utf8") !== mdContent) {
      console.error("[gen-docs] FAILED: docs/REFERENCE.md is out of sync with src/**/*.up");
      drift = true;
    }
    if (!fs.existsSync(refUpxPath) || fs.readFileSync(refUpxPath, "utf8") !== upxContent) {
      console.error("[gen-docs] FAILED: website/src/data/reference.upx is out of sync with src/**/*.up");
      drift = true;
    }
    if (drift) {
      console.error("[gen-docs] Run `node scripts/gen-docs.mjs` to regenerate reference files.");
      process.exit(1);
    }
    console.log(
      `[gen-docs] PASS: ${totalSymbols}/${totalSymbols} symbols documented (100% coverage) across ${modules.length} modules; REFERENCE.md and reference.upx are in sync.`
    );
    return;
  }

  fs.mkdirSync(path.dirname(refMdPath), { recursive: true });
  fs.mkdirSync(path.dirname(refUpxPath), { recursive: true });
  fs.writeFileSync(refMdPath, mdContent, "utf8");
  fs.writeFileSync(refUpxPath, upxContent, "utf8");
  console.log(
    `[gen-docs] Generated docs/REFERENCE.md and website/src/data/reference.upx (${totalSymbols} symbols, 100% docstring coverage).`
  );
}

main();
