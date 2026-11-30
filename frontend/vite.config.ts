import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// Dev: proxy API (smartflow api, cổng 8000). Build: FastAPI serve frontend/dist ở `/`.
const api = "http://127.0.0.1:8000";
export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      "^/(health|scenarios|network|runs|compare)": api,
      "/ws": { target: api, ws: true },
    },
  },
});
