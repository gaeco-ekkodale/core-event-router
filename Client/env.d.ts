// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

// Variables the federated bundle reads. The image carries placeholders that
// _docker/docker-entrypoint.sh replaces at container start.
export const ENV_SCHEMA = {
  VITE_API_URL: null,
} as const;

// Variables only StandaloneApp reads (npm run dev). Set them in .env.
export const DEV_ONLY_ENV_SCHEMA = {
  VITE_KEYCLOAK_AUTHORITY: null,
  VITE_KEYCLOAK_CLIENT_ID: null,
} as const;

type GeneratedEnv = {
  readonly [K in keyof typeof ENV_SCHEMA]: string;
} & {
  readonly [K in keyof typeof DEV_ONLY_ENV_SCHEMA]: string;
};

declare global {
  interface ImportMetaEnv extends GeneratedEnv {
    // Set by Vite: true on the dev server only.
    readonly DEV: boolean;
  }
  interface ImportMeta {
    readonly env: ImportMetaEnv;
  }
}

export {};
