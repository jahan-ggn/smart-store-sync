import { execFileSync } from "node:child_process";
import { X509Certificate } from "node:crypto";
import {
  existsSync,
  mkdtempSync,
  readFileSync,
  renameSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { dirname, join } from "node:path";
import process from "node:process";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { parseEnv } from "node:util";

const root = fileURLToPath(new URL("../", import.meta.url));
const domain = "sync.smartstoresync.com";
const nginxDirectory = "/etc/nginx/conf.d";
const certificateDirectory = "/etc/letsencrypt/live/smart-store-sync-wildcard";
const certificatePath = join(certificateDirectory, "fullchain.pem");
const keyPath = join(certificateDirectory, "privkey.pem");
const managed = "# Managed by scripts/deploy-merchant.mjs\n";
const importPath = "/api/source/imports";

function run(command, args, options = {}) {
  return execFileSync(command, args, {
    cwd: root,
    stdio: "inherit",
    ...options,
  });
}

function nginxConfig(host, port) {
  return `${managed}server {
    listen 80;
    server_name ${host};
    return 301 https://${host}$request_uri;
}

server {
    listen 443 ssl;
    server_name ${host};
    ssl_certificate ${certificatePath};
    ssl_certificate_key ${keyPath};
    client_max_body_size 50m;

    location / {
        proxy_pass http://127.0.0.1:${port};
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_read_timeout 90s;
    }
}
`;
}

function installRoute(path, host, config) {
  const previous = existsSync(path) ? readFileSync(path, "utf8") : null;
  if (previous !== null && !previous.startsWith(managed)) {
    throw new Error(`Refusing to overwrite unmanaged Nginx config: ${path}`);
  }
  const staging = mkdtempSync(join(dirname(path), ".sss-nginx-"));
  const temp = join(staging, "route");
  function replace(contents) {
    writeFileSync(temp, contents, { mode: 0o644 });
    renameSync(temp, path);
  }
  try {
    replace(config);
    try {
      const loaded = run("nginx", ["-T"], {
        encoding: "utf8",
        stdio: ["ignore", "pipe", "inherit"],
      });
      const routes = [
        ...loaded.matchAll(/^\s*server_name\s+([^;]+);/gm),
      ].filter((match) => match[1].trim().split(/\s+/).includes(host));
      if (
        !loaded.includes(`# configuration file ${path}:`) ||
        routes.length !== 2
      ) {
        throw new Error(
          `Nginx config is missing or has duplicate routes for ${host}.`,
        );
      }
      run("systemctl", ["reload", "nginx"]);
    } catch (error) {
      if (previous === null) unlinkSync(path);
      else replace(previous);
      throw error;
    }
  } finally {
    rmSync(staging, { recursive: true, force: true });
  }
}

async function waitForApp(port) {
  const url = `http://127.0.0.1:${port}${importPath}`;
  for (let attempt = 0; attempt < 30; attempt++) {
    const response = await fetch(url, {
      redirect: "manual",
      signal: AbortSignal.timeout(1500),
    }).catch(() => null);
    await response?.body?.cancel().catch(() => undefined);
    if (response?.status === 405) return;
    await delay(1000);
  }
  throw new Error(`The merchant app never returned HTTP 405 at ${url}.`);
}

async function main() {
  const [merchant, ...extra] = process.argv.slice(2);
  if (
    extra.length ||
    !/^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(merchant ?? "") ||
    merchant.length > 40
  ) {
    throw new Error("Usage: node scripts/deploy-merchant.mjs <merchant-slug>");
  }
  const envFile = join(root, "merchants", merchant, ".env");
  const settings = parseEnv(readFileSync(envFile, "utf8"));
  const host = `${merchant}.${domain}`;
  const port = Number(settings.SSS_HOST_PORT);
  if (settings.SHOPIFY_APP_URL !== `https://${host}`) {
    throw new Error(
      `SHOPIFY_APP_URL in merchants/${merchant}/.env must be https://${host}.`,
    );
  }
  if (
    !/^\d{4,5}$/.test(settings.SSS_HOST_PORT ?? "") ||
    port < 1024 ||
    port > 65535
  ) {
    throw new Error("SSS_HOST_PORT must be a valid unprivileged host port.");
  }
  if (!existsSync(certificatePath) || !existsSync(keyPath)) {
    throw new Error(
      `Install the shared wildcard certificate at ${certificateDirectory} first.`,
    );
  }
  const certificate = new X509Certificate(readFileSync(certificatePath));
  if (
    !certificate.checkHost(host) ||
    Date.parse(certificate.validTo) <= Date.now()
  ) {
    throw new Error(
      `The configured certificate is expired or does not cover ${host}.`,
    );
  }

  const project = `smart-store-sync-${merchant}`;
  const base = ["compose", "--env-file", envFile, "-p", project];
  const env = {
    ...process.env,
    SSS_ENV_FILE: envFile,
    SSS_HOST_PORT: String(port),
    SSS_DATABASE_VOLUME: settings.SSS_DATABASE_VOLUME || `${project}-database`,
    SSS_IMPORTS_VOLUME: settings.SSS_IMPORTS_VOLUME || `${project}-imports`,
  };
  run("docker", [...base, "config", "--quiet"], { env });
  run("docker", [...base, "up", "-d", "--no-build"], { env });
  await waitForApp(port);
  installRoute(
    join(nginxDirectory, `${project}.conf`),
    host,
    nginxConfig(host, port),
  );
  run("docker", [...base, "ps", "-a"], { env });
  console.log(`Deployed https://${host} → 127.0.0.1:${port}.`);
  console.log(`Cartpe delivery endpoint: https://${host}${importPath}`);
}

main().catch((error) => {
  console.error(error.message);
  process.exitCode = 1;
});
