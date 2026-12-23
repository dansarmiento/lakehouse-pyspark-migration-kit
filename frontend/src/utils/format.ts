export function formatExactCurrency(rawDecimal: string): string {
  const trimmed = rawDecimal.trim();
  const match = /^(-?)(\d+)(?:\.(\d+))?$/.exec(trimmed);
  if (!match) {
    return `$${trimmed}`;
  }
  const sign = match[1] ?? "";
  const whole = match[2] ?? "0";
  const fracRaw = match[3] ?? "";
  const frac = (fracRaw + "00").slice(0, 2);
  const grouped = whole.replace(/\B(?=(\d{3})+(?!\d))/g, ",");
  return `${sign}$${grouped}.${frac}`;
}

export function formatInteger(value: number): string {
  return new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 }).format(value);
}

export function formatBytes(bytes: number): string {
  if (bytes === 0) {
    return "0 B";
  }
  if (bytes >= 1_048_576) {
    return `${(bytes / 1_048_576).toFixed(2)} MiB`;
  }
  if (bytes >= 1024) {
    return `${(bytes / 1024).toFixed(1)} KiB`;
  }
  return `${bytes} B`;
}

export function formatUtcTimestamp(iso: string): string {
  const parsed = new Date(iso);
  if (Number.isNaN(parsed.getTime())) {
    return iso;
  }
  return parsed.toISOString().replace("T", " ").replace(/\.\d{3}Z$/, " UTC");
}

export interface DiffRow {
  leftNum: number | null;
  leftText: string;
  rightNum: number | null;
  rightText: string;
  kind: "same" | "added" | "removed" | "changed";
}

function normalizePlanLine(line: string): string {
  return line
    .replace(/#\d+/g, "#_")
    .replace(/plan_id=\d+/g, "plan_id=_")
    .replace(/codegen id : \d+/g, "codegen id : _")
    .replace(/\(\d+\)/g, "(_)")
    .trim();
}

export function computeSideBySideDiff(leftText: string, rightText: string): DiffRow[] {
  const leftLines = leftText.split(/\r?\n/);
  const rightLines = rightText.split(/\r?\n/);

  const leftNorm = leftLines.map(normalizePlanLine);
  const rightNorm = rightLines.map(normalizePlanLine);

  const m = leftLines.length;
  const n = rightLines.length;

  // Bounded LCS for plan diffs (plans are ~100-450 lines).
  if (m * n > 250_000) {
    const maxLen = Math.max(m, n);
    const rows: DiffRow[] = [];
    for (let i = 0; i < maxLen; i += 1) {
      const l = leftLines[i];
      const r = rightLines[i];
      if (l !== undefined && r !== undefined) {
        rows.push({
          leftNum: i + 1,
          leftText: l,
          rightNum: i + 1,
          rightText: r,
          kind: leftNorm[i] === rightNorm[i] ? "same" : "changed",
        });
      } else if (l !== undefined) {
        rows.push({ leftNum: i + 1, leftText: l, rightNum: null, rightText: "", kind: "removed" });
      } else if (r !== undefined) {
        rows.push({ leftNum: null, leftText: "", rightNum: i + 1, rightText: r, kind: "added" });
      }
    }
    return rows;
  }

  const dp: Uint16Array[] = Array.from({ length: m + 1 }, () => new Uint16Array(n + 1));
  for (let i = m - 1; i >= 0; i -= 1) {
    const row = dp[i]!;
    const nextRow = dp[i + 1]!;
    for (let j = n - 1; j >= 0; j -= 1) {
      if (leftNorm[i] === rightNorm[j]) {
        row[j] = (nextRow[j + 1] ?? 0) + 1;
      } else {
        const down = nextRow[j] ?? 0;
        const right = row[j + 1] ?? 0;
        row[j] = down >= right ? down : right;
      }
    }
  }

  const rawOps: Array<{ kind: "same" | "removed" | "added"; leftIdx?: number; rightIdx?: number }> =
    [];
  let i = 0;
  let j = 0;
  while (i < m && j < n) {
    if (leftNorm[i] === rightNorm[j]) {
      rawOps.push({ kind: "same", leftIdx: i, rightIdx: j });
      i += 1;
      j += 1;
    } else if ((dp[i + 1]?.[j] ?? 0) >= (dp[i]?.[j + 1] ?? 0)) {
      rawOps.push({ kind: "removed", leftIdx: i });
      i += 1;
    } else {
      rawOps.push({ kind: "added", rightIdx: j });
      j += 1;
    }
  }
  while (i < m) {
    rawOps.push({ kind: "removed", leftIdx: i });
    i += 1;
  }
  while (j < n) {
    rawOps.push({ kind: "added", rightIdx: j });
    j += 1;
  }

  // Pair adjacent removed + added blocks side-by-side for compact visual scanning.
  const rows: DiffRow[] = [];
  let cursor = 0;
  while (cursor < rawOps.length) {
    const current = rawOps[cursor]!;
    if (current.kind === "same") {
      const li = current.leftIdx!;
      const ri = current.rightIdx!;
      rows.push({
        leftNum: li + 1,
        leftText: leftLines[li] ?? "",
        rightNum: ri + 1,
        rightText: rightLines[ri] ?? "",
        kind: "same",
      });
      cursor += 1;
      continue;
    }

    const removedBlock: number[] = [];
    const addedBlock: number[] = [];
    while (cursor < rawOps.length && rawOps[cursor]!.kind !== "same") {
      const op = rawOps[cursor]!;
      if (op.kind === "removed" && op.leftIdx !== undefined) {
        removedBlock.push(op.leftIdx);
      } else if (op.kind === "added" && op.rightIdx !== undefined) {
        addedBlock.push(op.rightIdx);
      }
      cursor += 1;
    }

    const blockLen = Math.max(removedBlock.length, addedBlock.length);
    for (let k = 0; k < blockLen; k += 1) {
      const li = removedBlock[k];
      const ri = addedBlock[k];
      if (li !== undefined && ri !== undefined) {
        rows.push({
          leftNum: li + 1,
          leftText: leftLines[li] ?? "",
          rightNum: ri + 1,
          rightText: rightLines[ri] ?? "",
          kind: "changed",
        });
      } else if (li !== undefined) {
        rows.push({
          leftNum: li + 1,
          leftText: leftLines[li] ?? "",
          rightNum: null,
          rightText: "",
          kind: "removed",
        });
      } else if (ri !== undefined) {
        rows.push({
          leftNum: null,
          leftText: "",
          rightNum: ri + 1,
          rightText: rightLines[ri] ?? "",
          kind: "added",
        });
      }
    }
  }

  return rows;
}
