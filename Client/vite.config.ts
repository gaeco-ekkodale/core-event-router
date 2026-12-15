// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import { federation } from "@module-federation/vite";
import { ENV_SCHEMA } from "./env.d";

export default defineConfig(({ mode }) => {
  const define: Record<string, string> = {};
  if (mode === "production") {
    // Placeholders, replaced at container start by _docker/docker-entrypoint.sh.
    Object.keys(ENV_SCHEMA).forEach((key) => {
      define[`import.meta.env.${key}`] = JSON.stringify(`${key}_PLACEHOLDER`);
    });
  }

  return {
    define,
    plugins: [
      react(),
      federation({
        name: "event-router",
        filename: "assets/remoteEntry.js",
        exposes: {
          "./App": "./src/App.tsx",
        },
        // Must match the PluginHost: one React tree, one router, one auth context.
        shared: {
          react: { singleton: true },
          "react-dom": { singleton: true },
          "react-router-dom": { singleton: true },
          "react-oidc-context": { singleton: true },
        },
        dts: false,
      }),
    ],
    build: {
      target: "esnext",
      rolldownOptions: {
        input: {},
        // No compress pass: it would rewrite the VITE_*_PLACEHOLDER strings the entrypoint replaces.
        output: { minify: { compress: false, mangle: true, codegen: true } },
      },
    },
    server: {
      host: "localhost",
      port: 3005,
      headers: { "Access-Control-Allow-Origin": "*" },
    },
  };
});
