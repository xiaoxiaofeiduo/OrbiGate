import assert from "node:assert/strict";
import test from "node:test";
import {formatList, setLocale} from "../src/admin_ui/i18n.js";
import chinese from "../src/admin_ui/locales/zh-CN.js";
import english from "../src/admin_ui/locales/en.js";

test("model names remain separated in both console locales", () => {
  const models = ["deepseek-flash", "deepseek-v4-pro"];
  setLocale("zh-CN");
  assert.equal(formatList(models), "deepseek-flash、deepseek-v4-pro");
  setLocale("en");
  assert.equal(formatList(models), "deepseek-flash, deepseek-v4-pro");
});

test("console catalogs have matching keys and placeholders", () => {
  assert.deepEqual(Object.keys(chinese).sort(), Object.keys(english).sort());
  const placeholders = (message) => [...message.matchAll(/\{\w+\}/g)].map(([name]) => name).sort();
  for (const key of Object.keys(chinese)) {
    assert.ok(chinese[key].trim() && english[key].trim(), key);
    assert.deepEqual(placeholders(chinese[key]), placeholders(english[key]), key);
  }
});
