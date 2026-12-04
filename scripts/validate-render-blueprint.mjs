import { createRequire } from "node:module";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";

const require = createRequire(import.meta.url);
const YAML = require("yaml");
const Ajv2020 = require("ajv/dist/2020").default;
const [schemaPath, blueprintPath = "render.yaml", ...extra] = process.argv.slice(2);

if (!schemaPath || extra.length) {
  console.error("Usage: node scripts/validate-render-blueprint.mjs <official-schema.json> [render.yaml]");
  process.exitCode = 2;
} else {
  try {
    const schemaFile = resolve(schemaPath);
    const blueprintFile = resolve(blueprintPath);
    const schema = JSON.parse(readFileSync(schemaFile, "utf8"));
    const blueprint = YAML.parse(readFileSync(blueprintFile, "utf8"));
    const ajv = new Ajv2020({ allErrors: true, strict: false, validateFormats: false, logger: false });
    const validate = ajv.compile(schema);
    if (!validate(blueprint)) {
      console.error(JSON.stringify(validate.errors, null, 2));
      process.exitCode = 1;
    } else {
      console.log(`Valid ${blueprintFile} against ${schema.$id} from ${schemaFile}`);
    }
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
