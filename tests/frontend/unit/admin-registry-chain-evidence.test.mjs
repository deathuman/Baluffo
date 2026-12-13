import test from "node:test";
import assert from "node:assert/strict";

import { renderSourcesTableHtml } from "../../../frontend/admin/render/sources.js";

function render(rows, mode = "pending") {
  return renderSourcesTableHtml(
    rows,
    mode,
    row => String(row.jobsFound ?? "0"),
    row => row._lastStatus || row.lastProbeStatus || "not_run",
    () => ({ label: "Manual review", tone: "warning", title: "Pending" })
  );
}

test("pending rows name chain members and the linking signal", () => {
  const rows = [
    {
      id: "static:listing_url:https://digital-legends.com/jobs",
      name: "Digital Legends",
      adapter: "static",
      listing_url: "https://digital-legends.com/jobs",
      jobsFound: 2,
      lastProbedAt: "2026-01-02T10:00:00+00:00",
      lastProbeStatus: "ok",
      discoveryMethod: "seed",
      probeEvidence: {
        neverFetched: false,
        lastAttemptAt: "2026-01-02T10:00:00+00:00",
        attemptKind: "probe",
        status: "ok",
        jobsFound: 2,
        source: "discovery",
        sourceDetail: "seed"
      },
      duplicateChain: {
        chainId: "chain-1",
        signal: "same_root_domain",
        memberCount: 2,
        approvableMemberCount: 2,
        members: [
          { id: "static:listing_url:https://digital-legends.com/jobs", name: "Digital Legends" },
          { id: "static:listing_url:https://careers.digital-legends.com/jobs", name: "Digital Legends Careers" }
        ]
      }
    },
    {
      id: "static:listing_url:https://careers.digital-legends.com/jobs",
      name: "Digital Legends Careers",
      adapter: "static",
      listing_url: "https://careers.digital-legends.com/jobs",
      duplicateChain: {
        chainId: "chain-1",
        signal: "same_root_domain",
        memberCount: 2,
        approvableMemberCount: 2,
        members: [
          { id: "static:listing_url:https://digital-legends.com/jobs", name: "Digital Legends" },
          { id: "static:listing_url:https://careers.digital-legends.com/jobs", name: "Digital Legends Careers" }
        ]
      }
    }
  ];

  const html = render(rows);

  assert.match(html, /Chain: Digital Legends Careers — same root domain/);
  assert.match(html, /Chain: Digital Legends — same root domain/);
  assert.equal((html.match(/data-ui="source-chain-approve"/g) || []).length, 1);
  assert.match(html, /Approve chain \(2\)/);
  assert.equal((html.match(/data-ui="source-chain-reject"/g) || []).length, 1);
  assert.match(html, /Last evidence: 2 postings/);
});

test("a never-fetched pending row says Never fetched instead of an empty field", () => {
  const html = render([
    {
      id: "pending-never",
      name: "Never Probed Studio",
      adapter: "static",
      listing_url: "https://never.example/jobs",
      discoveryMethod: "web_search",
      probeEvidence: {
        neverFetched: true,
        source: "discovery",
        sourceDetail: "web_search",
        jobsFound: null
      }
    }
  ]);

  assert.match(html, /Never fetched/);
  assert.match(html, /discovery: web_search/);
  assert.doesNotMatch(html, /Probe time unknown/);
});

test("an exact duplicate is marked blocked and cannot be selected", () => {
  const html = render([
    {
      id: "lever:account:studio",
      name: "Studio primary",
      adapter: "lever",
      listing_url: "https://jobs.lever.co/studio",
      duplicateChain: {
        chainId: "chain-lever",
        signal: "same_adapter_tenant",
        memberCount: 2,
        approvableMemberCount: 1,
        members: [
          { id: "lever:account:studio", name: "Studio primary" },
          { id: "lever:account:studio-board", name: "Studio duplicate", exactDuplicate: true }
        ]
      }
    },
    {
      id: "lever:account:studio-board",
      name: "Studio duplicate",
      adapter: "lever",
      listing_url: "https://jobs.lever.co/studio",
      approvalBlocked: true,
      approvalBlockReason: "exact_duplicate",
      exactDuplicateOfSourceId: "lever:account:studio",
      exactDuplicateOfState: "pending",
      duplicateChain: {
        chainId: "chain-lever",
        signal: "same_adapter_tenant",
        memberCount: 2,
        approvableMemberCount: 1,
        members: [
          { id: "lever:account:studio", name: "Studio primary" },
          { id: "lever:account:studio-board", name: "Studio duplicate", exactDuplicate: true }
        ]
      }
    }
  ]);

  assert.match(html, /Exact duplicate \(blocked\)/);
  assert.match(html, /Exact duplicate of lever:account:studio/);
  assert.match(html, /class="pending-source-checkbox"[^>]*disabled/);
  assert.equal((html.match(/data-ui="source-chain-approve"/g) || []).length, 1);
  assert.equal((html.match(/data-ui="source-reject-exact"/g) || []).length, 1);
  assert.equal((html.match(/data-ui="source-chain-reject"/g) || []).length, 1);
});

test("an old payload without chain or evidence fields still renders the table", () => {
  const html = render([
    {
      id: "legacy-pending",
      name: "Legacy Studio",
      adapter: "static",
      listing_url: "https://legacy.example/jobs",
      status: "healthy",
      jobsFound: 1
    }
  ]);

  assert.match(html, /Legacy Studio/);
  assert.match(html, /https:\/\/legacy\.example\/jobs/);
  assert.match(html, /Manual review/);
  assert.doesNotMatch(html, /Chain:/);
  assert.doesNotMatch(html, /source-chain-approve/);
});

test("chain controls stay on a loaded member when the leader is filtered out", () => {
  const hiddenLeader = {
    id: "chain-hidden",
    name: "Hidden leader",
    adapter: "static",
    listing_url: "https://hidden.example/jobs"
  };
  const visible = {
    id: "chain-visible",
    name: "Visible member",
    adapter: "static",
    listing_url: "https://visible.example/jobs",
    duplicateChain: {
      chainId: "chain-filtered",
      signal: "same_root_domain",
      memberCount: 2,
      approvableMemberCount: 2,
      members: [hiddenLeader, { id: "chain-visible", name: "Visible member" }]
    }
  };

  const html = render([visible]);

  assert.match(html, /Chain: Hidden leader — same root domain/);
  assert.match(html, /Approve chain \(2\)/);
  assert.match(html, /Reject chain \(2\)/);
  assert.equal((html.match(/data-ui="source-chain-approve"/g) || []).length, 1);
});

test("malformed chain counts fall back to the member list instead of NaN", () => {
  const html = render([
    {
      id: "chain-malformed",
      name: "Malformed count",
      adapter: "static",
      listing_url: "https://malformed.example/jobs",
      duplicateChain: {
        chainId: "chain-malformed",
        signal: "same_root_domain",
        memberCount: "many",
        approvableMemberCount: "many",
        members: [
          { id: "chain-malformed", name: "Malformed count" },
          { id: "chain-other", name: "Other member" }
        ]
      }
    }
  ]);

  assert.doesNotMatch(html, /NaN/);
  assert.match(html, /Reject chain \(2\)/);
  assert.match(html, /Approve chain \(2\)/);
});

test("a check attempt is labelled Check, not Fetch", () => {
  const html = render([
    {
      id: "checked-source",
      name: "Checked Studio",
      adapter: "static",
      listing_url: "https://checked.example/jobs",
      probeEvidence: {
        neverFetched: false,
        lastAttemptAt: "2026-01-02T10:00:00+00:00",
        attemptKind: "check",
        status: "ok",
        jobsFound: 3,
        source: "discovery"
      }
    }
  ]);

  assert.match(html, /Check 2026-01-02 10:00/);
  assert.doesNotMatch(html, /Fetch 2026-01-02 10:00/);
});

test("a fetched row without a posting count says the count is not recorded", () => {
  const html = render([
    {
      id: "fetched-no-count",
      name: "Fetched Studio",
      adapter: "static",
      listing_url: "https://fetched.example/jobs",
      probeEvidence: {
        neverFetched: false,
        lastAttemptAt: "2026-01-02T10:00:00+00:00",
        status: "ok",
        jobsFound: null,
        source: "discovery"
      }
    }
  ]);

  assert.match(html, /Posting count not recorded/);
});
