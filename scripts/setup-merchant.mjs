import { execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  rmdirSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:net";
import { join } from "node:path";
import process from "node:process";
import { createInterface } from "node:readline/promises";
import { fileURLToPath } from "node:url";
import { parseEnv } from "node:util";

const slugPattern = /^[a-z0-9]+(?:-[a-z0-9]+)*$/;
const domainPattern = /^(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+[a-z0-9]+$/;
const usage =
  "Usage: node scripts/setup-merchant.mjs [<slug> <store.myshopify.com> <app-hostname> <client-id> [<app-name>]]";

async function promptForMerchant() {
  const prompt = createInterface({
    input: process.stdin,
    output: process.stdout,
  });
  try {
    const merchant = await prompt.question("Merchant folder name: ");
    const appName = await prompt.question("Shopify app name: ");
    const shop = await prompt.question("Shopify store domain: ");
    const hostname = await prompt.question("App hostname: ");
    const clientId = await prompt.question("Shopify Client ID: ");

    return [merchant, shop, hostname, clientId, appName].map((value) =>
      value.trim(),
    );
  } finally {
    prompt.close();
  }
}

function promptForSecret() {
  try {
    return execFileSync(
      "/bin/bash",
      [
        "-c",
        [
          "IFS= read -rs -p 'Shopify Client Secret: ' merchant_secret || exit 1",
          "printf '\\n' >&2",
          'printf "%s" "$merchant_secret"',
        ].join("\n"),
      ],
      { encoding: "utf8", stdio: ["inherit", "pipe", "inherit"] },
    ).trim();
  } catch {
    throw new Error("Client secret entry canceled.");
  }
}

function readEnv(path) {
  return parseEnv(readFileSync(path, "utf8"));
}

function setToml(toml, key, value) {
  const entry = new RegExp(`^${key}[ \t]*=.*$`, "gm");
  if ((toml.match(entry) ?? []).length !== 1) {
    throw new Error(`Expected exactly one ${key} in shopify.app.toml.`);
  }
  return toml.replace(entry, () => `${key} = ${JSON.stringify(value)}`);
}

function isPortAvailable(port) {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once("error", (error) => {
      if (error.code === "EADDRINUSE") resolve(false);
      else reject(error);
    });
    server.listen({ host: "127.0.0.1", port }, () => {
      server.close(() => resolve(true));
    });
  });
}

async function nextPort() {
  const merchantEnvs = readdirSync("merchants", { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => join("merchants", entry.name, ".env"));
  const legacyEnvs = readdirSync(".", { withFileTypes: true })
    .filter((entry) => entry.isFile() && entry.name.startsWith(".env."))
    .map((entry) => entry.name);
  const reserved = new Set(
    [...merchantEnvs, ...legacyEnvs]
      .filter(existsSync)
      .map((file) => Number(readEnv(file).SSS_HOST_PORT)),
  );

  for (let port = 3010; port <= 3099; port++) {
    if (!reserved.has(port) && (await isPortAvailable(port))) return port;
  }
  throw new Error("No free merchant port in 3010–3099.");
}

function envLine([key, value]) {
  if (/['\\\r\n\0]/.test(value)) {
    throw new Error(
      `${key} must be a single-line value without single quotes or backslashes.`,
    );
  }
  return `${key}='${value}'`;
}

async function main() {
  const args = process.argv.slice(2);
  const interactive = args.length === 0 && process.stdin.isTTY;
  if (!interactive && args.length !== 4 && args.length !== 5) {
    throw new Error(usage);
  }

  const [merchant, shop, hostname, clientId, appName] = interactive
    ? await promptForMerchant()
    : args;

  if (
    !slugPattern.test(merchant ?? "") ||
    merchant.length > 40 ||
    !domainPattern.test(shop ?? "") ||
    !shop.endsWith(".myshopify.com") ||
    !domainPattern.test(hostname ?? "") ||
    !/^[a-f0-9]{32}$/i.test(clientId ?? "")
  ) {
    throw new Error(
      `Enter a lowercase merchant slug, a myshopify.com domain, a hostname without https://, and a 32-character hexadecimal Client ID.\n${usage}`,
    );
  }

  const name = appName?.trim() || `Smart Store Sync - ${merchant}`;
  if (/[\r\n]/.test(name)) {
    throw new Error("Shopify app name must be a single line.");
  }

  process.chdir(fileURLToPath(new URL("../", import.meta.url)));
  const secret = interactive
    ? promptForSecret()
    : readFileSync(0, "utf8").trim();
  if (!secret) throw new Error("A Shopify Client Secret is required.");

  const lock = ".merchant-setup.lock";
  const folder = join("merchants", merchant);
  const configName = `shopify.app.${merchant}.toml`;
  mkdirSync("merchants", { recursive: true, mode: 0o700 });
  mkdirSync(lock);
  try {
    if (
      existsSync(folder) ||
      existsSync(`.env.${merchant}`) ||
      existsSync(configName)
    ) {
      throw new Error(
        `Configuration already exists for ${merchant}. Use a new folder name for a fresh test.`,
      );
    }

    const source = readEnv(".env.production");
    if (!source.SOURCE_API_BASE_URL || !source.SOURCE_WEBHOOK_SECRET) {
      throw new Error(
        "Set SOURCE_API_BASE_URL and SOURCE_WEBHOOK_SECRET in .env.production.",
      );
    }

    const url = `https://${hostname}`;
    let toml = readFileSync("shopify.app.toml", "utf8");
    for (const [key, value] of Object.entries({
      client_id: clientId,
      name,
      handle: `smart-store-sync-${clientId.slice(0, 8).toLowerCase()}`,
      application_url: url,
      redirect_urls: [`${url}/auth/callback`],
    })) {
      toml = setToml(toml, key, value);
    }

    const scopes = toml.match(/^scopes[ \t]*=[ \t]*"([^"]+)"/m)?.[1];
    if (!scopes) throw new Error("Missing access scopes in shopify.app.toml.");

    const port = await nextPort();
    const prefix = `smart-store-sync-${merchant}`;
    const env = Object.entries({
      SHOPIFY_API_KEY: clientId,
      SHOPIFY_API_SECRET: secret,
      SHOPIFY_APP_URL: url,
      SCOPES: scopes,
      SOURCE_API_BASE_URL: source.SOURCE_API_BASE_URL,
      SOURCE_WEBHOOK_SECRET: source.SOURCE_WEBHOOK_SECRET,
      SOURCE_TOKEN_ENCRYPTION_KEY: randomBytes(32).toString("base64"),
      SSS_HOST_PORT: String(port),
      SSS_DATABASE_VOLUME: `${prefix}-database`,
      SSS_IMPORTS_VOLUME: `${prefix}-imports`,
    }).map(envLine);

    mkdirSync(folder, { mode: 0o700 });
    try {
      writeFileSync(
        join(folder, ".env"),
        [`# Shopify store: ${shop}`, ...env, ""].join("\n"),
        { flag: "wx", mode: 0o600 },
      );
      writeFileSync(join(folder, configName), toml, { flag: "wx" });
    } catch (error) {
      rmSync(folder, { recursive: true, force: true });
      throw error;
    }

    console.log(
      `Created ${folder}/.env and ${folder}/${configName} on port ${port}.`,
    );
  } finally {
    rmdirSync(lock);
  }
}

main().catch((error) => {
  console.error(error.message);
  process.exitCode = 1;
});
