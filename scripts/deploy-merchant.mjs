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
const cartpeApi = "http://127.0.0.1:8000/api";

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

async function waitForApp(url) {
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

function activationSettings(
  folder,
  merchant,
  subscriptionId,
  envText,
  settings,
) {
  const shop = envText.match(
    /^# Shopify store: ([a-z0-9][a-z0-9-]*\.myshopify\.com)[ \t\r]*$/m,
  )?.[1];
  if (!shop)
    throw new Error("Missing Shopify store in the generated merchant .env.");
  const secret = settings.SOURCE_WEBHOOK_SECRET;
  if (!/^[a-f0-9]{64}$/.test(secret ?? "")) {
    throw new Error(
      "SOURCE_WEBHOOK_SECRET must contain 64 lowercase hexadecimal characters.",
    );
  }

  const tokenFile = join(folder, ".env.shopify-cli");
  const { SHOPIFY_APP_AUTOMATION_TOKEN: token } = parseEnv(
    readFileSync(tokenFile, "utf8"),
  );
  if (!token)
    throw new Error(`Set SHOPIFY_APP_AUTOMATION_TOKEN in ${tokenFile}.`);

  const cartpeEnvFile = process.env.CARTPE_ENV_FILE || "/root/cartpe-sync/.env";
  const cartpe = parseEnv(readFileSync(cartpeEnvFile, "utf8"));
  if (!cartpe.ADMIN_API_KEY || !cartpe.SHOPIFY_DELIVERY_ROUTES_FILE) {
    throw new Error(
      `Set ADMIN_API_KEY and SHOPIFY_DELIVERY_ROUTES_FILE in ${cartpeEnvFile}.`,
    );
  }

  const config = readFileSync(
    join(folder, `shopify.app.${merchant}.toml`),
    "utf8",
  );
  const clientId = config.match(
    /^client_id[ \t]*=[ \t]*"([^"]+)"[ \t\r]*$/m,
  )?.[1];
  const appUrl = config.match(
    /^application_url[ \t]*=[ \t]*"([^"]+)"[ \t\r]*$/m,
  )?.[1];
  const redirects = config.match(
    /^redirect_urls[ \t]*=[ \t]*(\[[^\r\n]*\])[ \t\r]*$/m,
  )?.[1];
  if (
    !/^[a-f0-9]{32}$/i.test(clientId ?? "") ||
    clientId !== settings.SHOPIFY_API_KEY ||
    appUrl !== settings.SHOPIFY_APP_URL ||
    !redirects?.includes(JSON.stringify(`${appUrl}/auth/callback`))
  ) {
    throw new Error(
      "Check the Shopify TOML client ID, hosted app URL, and /auth/callback redirect against the merchant .env.",
    );
  }
  run("shopify", ["version"]);

  return {
    subscriptionId,
    shop,
    config,
    token,
    secret,
    apiKey: cartpe.ADMIN_API_KEY,
    endpoint: `${appUrl}${importPath}`,
  };
}

async function activateMerchant(merchant, activation) {
  await waitForApp(activation.endpoint);

  const configName = `release-${merchant}`;
  const staged = join(root, `shopify.app.${configName}.toml`);
  writeFileSync(staged, activation.config, { flag: "wx", mode: 0o600 });
  try {
    run(
      "shopify",
      [
        "app",
        "deploy",
        "--config",
        configName,
        "--allow-updates",
        "--no-input",
      ],
      {
        env: { ...process.env, SHOPIFY_APP_AUTOMATION_TOKEN: activation.token },
      },
    );
  } finally {
    unlinkSync(staged);
  }

  console.log(`Released Shopify configuration for ${activation.shop}.`);
  const response = await fetch(
    `${cartpeApi}/subscriptions/${activation.subscriptionId}/shopify-delivery`,
    {
      method: "PUT",
      headers: {
        "Content-Type": "application/json",
        "api-key": activation.apiKey,
      },
      body: JSON.stringify({
        buyer_domain: `https://${activation.shop}`,
        endpoint: activation.endpoint,
        signing_secret: activation.secret,
      }),
      redirect: "error",
      signal: AbortSignal.timeout(10000),
    },
  );
  await response.body?.cancel();
  if (!response.ok) {
    throw new Error(
      `Cartpe could not register subscription ${activation.subscriptionId} for ${activation.shop} (HTTP ${response.status}).`,
    );
  }
  console.log(
    `Registered Cartpe delivery for subscription ${activation.subscriptionId}.`,
  );
}

async function main() {
  const [merchant, flag, subscriptionId, ...extra] = process.argv.slice(2);
  if (
    extra.length ||
    !/^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(merchant ?? "") ||
    merchant.length > 40 ||
    (flag !== undefined &&
      (flag !== "--activate" || !/^[1-9]\d*$/.test(subscriptionId ?? "")))
  ) {
    throw new Error(
      "Usage: node scripts/deploy-merchant.mjs <merchant-slug> [--activate <cartpe-subscription-id>]",
    );
  }
  const folder = join(root, "merchants", merchant);
  const envFile = join(folder, ".env");
  const envText = readFileSync(envFile, "utf8");
  const settings = parseEnv(envText);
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

  const activation =
    flag === "--activate"
      ? activationSettings(folder, merchant, subscriptionId, envText, settings)
      : null;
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
  await waitForApp(`http://127.0.0.1:${port}${importPath}`);
  installRoute(
    join(nginxDirectory, `${project}.conf`),
    host,
    nginxConfig(host, port),
  );
  run("docker", [...base, "ps", "-a"], { env });
  console.log(`Deployed https://${host} → 127.0.0.1:${port}.`);
  console.log(`Cartpe delivery endpoint: https://${host}${importPath}`);
  if (activation) await activateMerchant(merchant, activation);
}

main().catch((error) => {
  console.error(error.message);
  process.exitCode = 1;
});
