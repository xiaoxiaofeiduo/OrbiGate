import chinese from "./locales/zh-CN.js";
import english from "./locales/en.js";

const defaultLocale = "zh-CN";
const preferenceKey = "orbigate.admin.locale";
const locales = {
  "zh-CN": {name: "简体中文", messages: chinese, listSeparator: "、"},
  en: {name: "English", messages: english, listSeparator: ", "},
};

export const languages = Object.entries(locales).map(([code, {name}]) => ({code, name}));
export let locale = defaultLocale;

try {
  const preferred = window.localStorage.getItem(preferenceKey);
  if (Object.hasOwn(locales, preferred)) locale = preferred;
} catch {
  // Language switching is available even when the browser blocks storage.
}

export function setLocale(code) {
  if (!Object.hasOwn(locales, code) || code === locale) return false;
  locale = code;
  try { window.localStorage.setItem(preferenceKey, locale); }
  catch { /* Keep the preference in memory for this session. */ }
  return true;
}

export function t(key, values = {}) {
  const messages = locales[locale].messages;
  const message = Object.hasOwn(messages, key) ? messages[key] : Object.hasOwn(chinese, key) ? chinese[key] : String(key ?? "");
  return message.replace(/\{(\w+)\}/g, (placeholder, name) =>
    Object.hasOwn(values, name) ? String(values[name]) : placeholder);
}

export const formatNumber = (value, options) => value == null ? "—" : value.toLocaleString(locale, options);
export const formatList = (items) => items.join(locales[locale].listSeparator);
export const calendarPeriods = ["day", "week", "month", "quarter"];
export const translatedOptions = (items) => items.map(([value, key]) => [value, t(key)]);
export const generationModes = [["", "bothGenerationModes"], ["json", "jsonGenerationOnly"], ["streaming", "streamingGenerationOnly"]];
export const generationModeName = (mode) => t(generationModes.find(([id]) => id === mode)?.[1] ?? mode);
export const tokenCategories = [
  ["total", "totalTokens"], ["input", "quotaInputTokens"], ["cached_input", "quotaCachedInputTokens"], ["output", "quotaOutputTokens"],
];
export const tokenCategoryName = (category = "total") => t(tokenCategories.find(([id]) => id === category)?.[1] ?? category);

const tokenCountEndpoints = {responses_input_tokens: "Responses", messages_count_tokens: "Messages"};
export const isTokenCountEndpoint = (endpoint) => Object.hasOwn(tokenCountEndpoints, endpoint);
export const endpointName = (endpoint) => isTokenCountEndpoint(endpoint)
  ? `${tokenCountEndpoints[endpoint]} · ${t("inputTokenCounting")}`
  : ({chat_completions: "Chat Completions", responses: "Responses", messages: "Messages"}[endpoint] || endpoint);
