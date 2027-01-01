import { createRoot } from "react-dom/client";
import { BrowserRouter, Navigate, Route, Routes, useParams } from "react-router-dom";
import { AppShell } from "@/components/app-shell";
import { WorkflowList } from "@/components/workflow-list";
import { HubWorkflowTrace } from "@/components/hub-workflow-trace";
import { DefinitionList } from "@/components/definition-list";
import { HubDefinitionDetail } from "@/components/hub-definition-detail";
import { OperationsDashboard } from "@/components/operations-dashboard";
import "./app/globals.css";

function WorkflowDetail() {
  const { id = "" } = useParams();
  return <HubWorkflowTrace workflowId={id} />;
}
function DefinitionDetail() {
  const { hub = "", id = "" } = useParams();
  return <HubDefinitionDetail hubId={hub} definitionId={id} />;
}
createRoot(document.getElementById("root")!).render(
  <BrowserRouter><AppShell><Routes>
    <Route path="/" element={<Navigate to="/operations" replace />} />
    <Route path="/hub" element={<Navigate to="/workflows?hub=hub" replace />} />
    <Route path="/operations/*" element={<OperationsDashboard />} />
    <Route path="/workflows" element={<WorkflowList />} />
    <Route path="/workflows/:id" element={<WorkflowDetail />} />
    <Route path="/definitions" element={<DefinitionList />} />
    <Route path="/definitions/hub/:hub/:id" element={<DefinitionDetail />} />
    <Route path="*" element={<div className="p-8">Page not found</div>} />
  </Routes></AppShell></BrowserRouter>,
);
