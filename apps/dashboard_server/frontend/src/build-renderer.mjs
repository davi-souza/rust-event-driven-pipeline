import { compile } from "svelte/compiler";
import { mkdir, readFile, writeFile } from "node:fs/promises";

const componentSource = await readFile(new URL("./App.svelte", import.meta.url), "utf8");
const styles = await readFile(new URL("./styles.css", import.meta.url), "utf8");
const compiled = compile(componentSource, {
  filename: "App.svelte",
  generate: "server"
});

await mkdir(new URL("../dist/", import.meta.url), { recursive: true });
await writeFile(new URL("../dist/App.server.mjs", import.meta.url), compiled.js.code);
await writeFile(new URL("../dist/styles.css", import.meta.url), styles);
await writeFile(
  new URL("../dist/render.mjs", import.meta.url),
  `import { render } from "svelte/server";
import App from "./App.server.mjs";
import { readFileSync } from "node:fs";

const input = await new Promise((resolve) => {
  let data = "";
  process.stdin.setEncoding("utf8");
  process.stdin.on("data", (chunk) => data += chunk);
  process.stdin.on("end", () => resolve(data));
});

const snapshot = JSON.parse(input || "{}");
const rendered = render(App, { props: { snapshot } });
const styles = readFileSync(new URL("./styles.css", import.meta.url), "utf8");

process.stdout.write(\`<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <style>\${styles}</style>
  \${rendered.head}
</head>
<body>\${rendered.body}</body>
</html>\`);
`
);
