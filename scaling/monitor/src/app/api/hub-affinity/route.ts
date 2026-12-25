import { NextResponse } from "next/server";
import { rejectDisabledHubMonitorQueries } from "@/lib/hub-monitor-queries";

export const dynamic = "force-dynamic";
export const runtime = "nodejs";

export async function GET() {
  const disabled = rejectDisabledHubMonitorQueries();
  if (disabled) return disabled;
  const base = process.env.WORKFLOW_HUB_URL;
  const token = process.env.WORKFLOW_HUB_TOKEN;
  const headers = { "Cache-Control": "no-store" };
  if (!base || !token) return NextResponse.json({ error: "Hub connection is not configured" }, { status: 503, headers });
  try {
    const response = await fetch(base.replace(/\/$/, "") + "/api/hub/workers/affinity-diagnostics", {
      headers: { Authorization: "Bearer " + token, Accept: "application/json" },
      signal: AbortSignal.timeout(8000), cache: "no-store",
    });
    if (!response.ok) return NextResponse.json({ error: "Affinity diagnostics unavailable" }, { status: response.status === 404 ? 404 : 502, headers });
    return NextResponse.json(await response.json(), { headers });
  } catch {
    return NextResponse.json({ error: "Affinity diagnostics unavailable" }, { status: 502, headers });
  }
}
