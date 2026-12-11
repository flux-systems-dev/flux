import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig({
  base: "/ui/",
  plugins: [react()],
  build: {
    outDir: process.env.FLUX_UI_OUT_DIR || "dist",
    emptyOutDir: true,
    sourcemap: false,
    target: "es2022",
    assetsInlineLimit: 4096,
    rollupOptions: {
      output: {
        manualChunks: undefined,
        entryFileNames: "assets/flux-ui.js",
        chunkFileNames: "assets/flux-ui-[name].js",
        assetFileNames: "assets/flux-ui.[ext]",
      },
    },
  },
});
