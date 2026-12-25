"use client";

import { useEffect, useState } from "react";
import { Card, CardHeader } from "./ui";

const fields = [
  ["hardMismatchChecks", "Hard mismatch checks"],
  ["beforeFallbackChecks", "Waiting before fallback"],
  ["preferredCreditDeferredChecks", "Preferred credit available"],
  ["requiredAdmissions", "Required admissions"],
  ["preferredAdmissions", "Preferred admissions"],
  ["fallbackAdmissions", "Fallback admissions"],
  ["verifiedRegistrations", "Verified registrations"],
  ["unverifiedRegistrations", "Unverified registrations"],
  ["rejectedRegistrations", "Rejected credentials"],
] as const;

type Snapshot = {
  scope: "hub-process";
  observedAt: string;
  sessions: { verified: number; unverified: number };
  counters: Record<(typeof fields)[number][0], number>;
};

export function AffinityDiagnostics() {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null);
  const [error, setError] = useState(false);
  useEffect(() => {
    let disposed = false;
    let active: AbortController | null = null;
    async function load() {
      if (active) return;
      const controller = new AbortController();
      active = controller;
      try {
        const response = await fetch("/api/hub-affinity", { cache: "no-store", signal: controller.signal });
        if (!response.ok) throw new Error("Unavailable");
        const data = await response.json() as Snapshot;
        if (data.scope !== "hub-process" || !data.sessions || !data.counters ||
            !Number.isFinite(data.sessions.verified) || !Number.isFinite(data.sessions.unverified) ||
            fields.some(([key]) => !Number.isFinite(data.counters[key]))) throw new Error("Invalid snapshot");
        if (!disposed) { setSnapshot(data); setError(false); }
      } catch {
        if (!disposed) { setSnapshot(null); setError(true); }
      } finally { active = null; }
    }
    void load();
    const timer = window.setInterval(load, 15000);
    return () => { disposed = true; window.clearInterval(timer); active?.abort(); };
  }, []);
  return <Card className="min-w-0">
    <CardHeader title="Processor affinity" description="One Hub process, not a cluster-wide total. Checks can repeat for the same candidate. Admissions count confirmed candidate leases only." />
    <div className="p-5">
      {!snapshot ? <p className="text-sm text-muted-foreground">{error ? "Affinity diagnostics unavailable on this Hub." : "Loading affinity diagnostics…"}</p> :
        <>
          <div className="grid grid-cols-2 gap-3 md:grid-cols-3">
            {([["Connected verified sessions", snapshot.sessions.verified],
              ["Connected unverified sessions", snapshot.sessions.unverified],
              ...fields.map(([key, label]) => [label, snapshot.counters[key]] as const)] as const).map(([label, value]) =>
                <div key={label} className="rounded-lg border border-border p-3">
                  <p className="text-xs text-muted-foreground">{label}</p>
                  <p className="mt-1 text-xl font-semibold tabular-nums">{value.toLocaleString()}</p>
                </div>)}
          </div>
          <p className="mt-3 text-xs text-muted-foreground">Observed {new Date(snapshot.observedAt).toLocaleTimeString()}. Counters reset on restart; a load-balanced request can reach another Hub. Use Grafana for aggregate rates.</p>
        </>}
    </div>
  </Card>;
}
