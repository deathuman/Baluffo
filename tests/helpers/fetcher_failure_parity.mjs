// Node side of the failure-bucket parity check. tests/test_fetcher_failure_parity.py
// runs the same fixture through src/fetcher_metrics.summarize_failure_report and
// compares the two outputs, so this script must only print JSON on stdout.
import { readFileSync } from "node:fs";

import { deriveFetcherFailureSummary } from "../../frontend/admin/domain/progress.js";

const [fixturePath] = process.argv.slice(2);
if (!fixturePath) throw new Error("usage: node fetcher_failure_parity.mjs <fixture.json>");

const fixture = JSON.parse(readFileSync(fixturePath, "utf8"));
const summaries = fixture.cases.map(entry => deriveFetcherFailureSummary(entry.report));
process.stdout.write(JSON.stringify(summaries));
