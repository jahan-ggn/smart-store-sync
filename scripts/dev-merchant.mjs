import { spawn } from "node:child_process";
import { readFileSync, unlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";
import { parseEnv } from "node:util";

const slugPattern = /^[a-z0-9]+(?:-[a-z0-9]+)*$/;
const devStorePattern = /^[a-z0-9][a-z0-9-]*\.myshopify\.com$/;

function main() {
  const [merchant, target, ...extra] = process.argv.slice(2);
  const worker = target === "--worker";
  if (
    !slugPattern.test(merchant ?? "") ||
    extra.length ||
    (!worker && !devStorePattern.test(target ?? ""))
  ) {
    throw new Error(
      "Usage: node scripts/dev-merchant.mjs <slug> <store.myshopify.com|--worker>",
    );
  }

  const root = fileURLToPath(new URL("../", import.meta.url));
  const folder = join(root, "merchants", merchant);
  const settings = parseEnv(readFileSync(join(folder, ".env"), "utf8"));
  const env = {
    ...process.env,
    ...settings,
    DATABASE_URL: `file:${join(tmpdir(), `sss-${merchant}.sqlite`)}`,
  };

  if (worker) {
    return run(
      process.execPath,
      ["--import", "tsx", "scripts/import-worker.ts"],
      {
        cwd: root,
        env,
      },
    );
  }

  delete env.SHOPIFY_APP_URL;
  const configName = `shopify.app.${merchant}.toml`;
  const source = readFileSync(join(folder, configName), "utf8");
  const updateUrls =
    /^[ \t]*automatically_update_urls_on_dev[ \t]*=[ \t]*(?:true|false)[ \t]*$/m;
  if (!updateUrls.test(source)) {
    throw new Error(
      `Set automatically_update_urls_on_dev under [build] in ${configName}.`,
    );
  }

  const staged = join(root, configName);
  try {
    writeFileSync(
      staged,
      source.replace(updateUrls, "automatically_update_urls_on_dev = true"),
      { flag: "wx" },
    );
  } catch (error) {
    if (error.code === "EEXIST") {
      throw new Error(
        `${configName} already exists at the app root. Stop its preview, or move the leftover file before retrying.`,
      );
    }
    throw error;
  }

  run(
    "npm",
    ["run", "dev", "--", "--config", merchant, "--store", target],
    {
      cwd: root,
      env,
    },
    () => unlinkSync(staged),
  );
}

function run(command, args, options, cleanup = () => {}) {
  const child = spawn(command, args, { ...options, stdio: "inherit" });
  const interrupt = () => child.kill("SIGINT");
  const terminate = () => child.kill("SIGTERM");
  process.once("SIGINT", interrupt);
  process.once("SIGTERM", terminate);
  child.once("error", (error) => console.error(error.message));
  child.once("close", (code, signal) => {
    process.removeListener("SIGINT", interrupt);
    process.removeListener("SIGTERM", terminate);
    try {
      cleanup();
      process.exitCode = code ?? (signal === "SIGINT" ? 130 : 1);
    } catch (error) {
      console.error(error.message);
      process.exitCode = 1;
    }
  });
}

try {
  main();
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
