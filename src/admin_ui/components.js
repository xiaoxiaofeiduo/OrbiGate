import {t, locale, formatNumber} from "/admin/i18n.js";

export const $ = (id) => document.getElementById(id);

export function el(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined && text !== null) node.textContent = String(text);
  if (className) node.className = className;
  return node;
}

export function box(className, ...children) {
  const node = el("div", null, className);
  node.append(...children.filter((child) => child !== undefined && child !== null));
  return node;
}

export function button(text, run, className, type = "button") {
  const node = el("button", text, className);
  node.type = type;
  if (run) node.addEventListener("click", run);
  return node;
}

export function tag(text, tone) {
  return el("span", text, "tag" + (tone ? " " + tone : ""));
}

export function card(title, ...children) {
  return box("card", title ? el("h2", title) : null, ...children);
}

export function cardHead(title, ...actions) {
  return box("card-head", el("h2", title), actions.length ? box("actions", ...actions) : null);
}

export function field(name, label, options = {}) {
  const {value, type = "text", required, choices, suggestions, multiple, min, max, step, pattern, placeholder, help} = options;
  const input = el(choices ? "select" : "input");
  input.name = name;
  if (choices) {
    input.multiple = Boolean(multiple);
    for (const entry of choices) {
      const [key, text] = Array.isArray(entry) ? entry : [entry, entry];
      const option = new Option(text, key);
      option.selected = multiple ? (value || []).includes(key) : String(value ?? "") === String(key);
      input.add(option);
    }
  } else {
    input.type = type;
    input.value = value ?? "";
    if (min != null) input.min = min;
    if (max != null) input.max = max;
    if (step != null) input.step = step;
    if (pattern) input.pattern = pattern;
    if (placeholder) input.placeholder = placeholder;
    if (type === "password") input.autocomplete = "new-password";
  }
  input.required = Boolean(required);
  const wrapper = el("label", null, "field");
  wrapper.append(el("span", label), input);
  if (suggestions) {
    const list = el("datalist");
    list.id = name + "-suggestions";
    list.append(...suggestions.map((value) => new Option(value, value)));
    input.setAttribute("list", list.id);
    wrapper.append(list);
  }
  if (help) wrapper.append(el("small", help));
  return wrapper;
}

export function choices(name, title, items, selected, type = "checkbox") {
  const group = el("fieldset");
  const options = el("div", null, "choices choice-list");
  for (const item of items) {
    const [value, title] = Array.isArray(item) ? item : [item, item];
    const label = el("label");
    const input = el("input");
    Object.assign(input, {type, name, value, checked: selected.includes(value)});
    label.append(input, el("span", title));
    options.append(label);
  }
  group.append(el("legend", title), options);
  return group;
}

export function grid(columns, rows, empty = t("empty")) {
  if (!rows.length) return el("p", empty, "not-found");
  const table = el("table");
  const header = table.createTHead().insertRow();
  for (const name of columns) {
    const cell = el("th", name);
    cell.scope = "col";
    header.append(cell);
  }
  const tbody = table.createTBody();
  for (const row of rows) {
    const current = tbody.insertRow();
    for (const value of row) {
      const cell = current.insertCell();
      if (value instanceof Node) cell.append(value);
      else cell.textContent = value ?? "—";
    }
  }
  return box("table-wrap", table);
}

export function metrics(items, className = "metrics") {
  const list = el("dl", null, className);
  for (const [label, value] of items) {
    list.append(box("metric", el("dt", label), el("dd", value ?? "—", "num")));
  }
  return list;
}

export function read(form) {
  const data = new FormData(form);
  return {
    get: (name) => String(data.get(name) ?? ""),
    all: (name) => data.getAll(name),
  };
}

export function integer(text) {
  if (text === "") return null;
  if (!/^\d+$/.test(text)) throw new Error(t("integerRequired"));
  const value = BigInt(text);
  if (value > 18446744073709551615n) throw new Error(t("numberOutOfRange"));
  return value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : value;
}

export function micros(text) {
  if (text === "") return null;
  if (!/^\d+(?:\.\d{1,6})?$/.test(text)) throw new Error(t("amountRequired"));
  const [whole, fraction = ""] = text.split(".");
  return integer((BigInt(whole) * 1000000n + BigInt(fraction.padEnd(6, "0"))).toString());
}

export function amount(value) {
  if (value == null || value === "") return "";
  if (typeof value === "number" && !Number.isInteger(value)) return (value / 1000000).toFixed(12).replace(/0+$/, "").replace(/\.$/, "");
  const n = BigInt(value);
  const fraction = String(n % 1000000n).padStart(6, "0").replace(/0+$/, "");
  return String(n / 1000000n) + (fraction ? "." + fraction : "");
}

export function parse(text) {
  return JSON.parse(text, (_, value, context) => {
    if (typeof value === "number" && Number.isInteger(value) && !Number.isSafeInteger(value)) {
      if (context && /^-?\d+$/.test(context.source)) return BigInt(context.source);
      throw new Error(t("largeIntegerRead"));
    }
    return value;
  });
}

export function encode(value, spacing) {
  return JSON.stringify(value, (_, item) => {
    if (typeof item !== "bigint") return item;
    if (!JSON.rawJSON) throw new Error(t("largeIntegerWrite"));
    return JSON.rawJSON(String(item));
  }, spacing);
}

export const time = (ms) => ms == null ? "—" : new Date(Number(ms)).toLocaleString(locale);
export const utcDateTime = (seconds) => new Date(Number(seconds) * 1000).toISOString().slice(0, 19);
export const duration = (s) => s == null ? "—" : `${formatNumber(Number(s) * 1000, {minimumFractionDigits: 1, maximumFractionDigits: 1})} ms`;
