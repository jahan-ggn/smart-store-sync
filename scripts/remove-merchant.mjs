import { execFileSync } from "node:child_process";
import {
  existsSync,
  mkdtempSync,
  readFileSync,
  renameSync,
  rmSync,
} from "node:fs";
import { dirname, join } from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";
import { parseEnv } from "node:util";

const root = fileURLToPath(new URL("../", import.meta.url));
const managedRoute = "# Managed by scripts/deploy-merchant.mjs\n";

function run(command, args, options = {}) {
  return execFileSync(command, args, {
    cwd: root,
    stdio: "inherit",
    ...options,
  });
}

function capture(command, args, options = {}) {
  return run(command, args, {
    ...options,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "inherit"],
  });
}

function existingVolumes() {
  return new Set(
    capture("docker", ["volume", "ls", "--format", "{{.Name}}"])
      .trim()
      .split("\n"),
  );
}

function removeNginxRoute(route) {
  if (!existsSync(route)) return;

  const staging = mkdtempSync(join(dirname(route), ".sss-remove-"));
  const savedRoute = join(staging, "route.conf");

  renameSync(route, savedRoute);

  try {
    run("nginx", ["-t"]);
    run("systemctl", ["reload", "nginx"]);
  } catch (error) {
    try {
      renameSync(savedRoute, route);
    } catch (restoreError) {
      throw new Error(
        `Could not restore the Nginx route. Backup: ${savedRoute}`,
        {
          cause: restoreError,
        },
      );
    }

    rmSync(staging, { recursive: true });
    throw error;
  }

  rmSync(staging, { recursive: true });
}

function main() {
  const [merchant, flag, ...extra] = process.argv.slice(2);
  if (
    !/^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(merchant ?? "") ||
    merchant.length > 40 ||
    extra.length ||
    (flag !== undefined && flag !== "--purge")
  ) {
    throw new Error("Usage: node scripts/remove-merchant.mjs <slug> [--purge]");
  }

  const project = `smart-store-sync-${merchant}`;
  const folder = join(root, "merchants", merchant);
  const envFile = join(folder, ".env");
  const route = `/etc/nginx/conf.d/${project}.conf`;
  const settings = parseEnv(readFileSync(envFile, "utf8"));
  const host = `${merchant}.sync.smartstoresync.com`;

  if (settings.SHOPIFY_APP_URL !== `https://${host}`) {
    throw new Error(`Expected SHOPIFY_APP_URL=https://${host} in ${envFile}.`);
  }

  const volumes = {
    database: `${project}-database`,
    imports: `${project}-imports`,
  };
  const env = {
    ...process.env,
    SSS_ENV_FILE: envFile,
    SSS_HOST_PORT: settings.SSS_HOST_PORT,
    SSS_DATABASE_VOLUME: settings.SSS_DATABASE_VOLUME || volumes.database,
    SSS_IMPORTS_VOLUME: settings.SSS_IMPORTS_VOLUME || volumes.imports,
  };
  const compose = [
    "compose",
    "--file",
    join(root, "compose.yaml"),
    "--env-file",
    envFile,
    "-p",
    project,
  ];

  const config = JSON.parse(
    capture("docker", [...compose, "config", "--format", "json"], { env }),
  );
  const configuredVolumes = Object.entries(config.volumes ?? {});
  if (
    config.name !== project ||
    configuredVolumes.length !== Object.keys(volumes).length ||
    configuredVolumes.some(
      ([key, volume]) => volume.external || volume.name !== volumes[key],
    )
  ) {
    throw new Error(
      "Compose project or volume names differ from merchant defaults.",
    );
  }

  const routeExists = existsSync(route);
  if (routeExists && !readFileSync(route, "utf8").startsWith(managedRoute)) {
    throw new Error(`Refusing to remove an unmanaged Nginx route at ${route}.`);
  }

  const present = existingVolumes();
  for (const name of Object.values(volumes)) {
    if (!present.has(name)) continue;
    const owner = capture("docker", [
      "volume",
      "inspect",
      "--format",
      '{{ index .Labels "com.docker.compose.project" }}',
      name,
    ]).trim();
    if (owner !== project) {
      throw new Error(`Docker volume ${name} does not belong to ${project}.`);
    }
  }

  console.log(`Merchant: ${merchant}`);
  console.log(`Compose project: ${project}`);
  console.log(`Volumes: ${Object.values(volumes).join(", ")}`);
  console.log(`Nginx route: ${route}${routeExists ? "" : " (already absent)"}`);
  console.log(`Merchant folder: ${folder}`);

  if (flag !== "--purge") {
    console.log("Preview only. Pass --purge to remove this deployment.");
    return;
  }

  removeNginxRoute(route);
  run("docker", [...compose, "down", "--volumes"], { env });

  const remaining = existingVolumes();
  if (Object.values(volumes).some((name) => remaining.has(name))) {
    throw new Error(
      "A merchant volume is still present. Check Docker before retrying.",
    );
  }

  rmSync(folder, { recursive: true });
  console.log(`Removed ${merchant}.`);
}

try {
  main();
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
