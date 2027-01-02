import { defineConfig, loadEnv } from "vite";
import react from "@vitejs/plugin-react";
import { fileURLToPath, URL } from "node:url";

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), "");
  const target = process.env.WORKFLOW_MONITOR_API_URL || env.WORKFLOW_MONITOR_API_URL || "http://127.0.0.1:5000";
  return {
    plugins: [react()],
    server: { port: 3000, proxy: { "/api": target, "/backend": target } },
    resolve: { alias: { "@": fileURLToPath(new URL("./src", import.meta.url)) } },
  };
});
