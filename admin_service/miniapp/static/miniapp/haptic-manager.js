(function (root, factory) {
  "use strict";
  const api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (!root || !root.document) return;
  let storage = null;
  try { storage = root.localStorage; } catch (_error) { /* Optional in private contexts. */ }
  root.HapticManager = api.createHapticManager({
    document: root.document, storage: storage, navigator: root.navigator,
    telegramHaptics: root.Telegram && root.Telegram.WebApp && root.Telegram.WebApp.HapticFeedback,
  });
})(typeof globalThis !== "undefined" ? globalThis : this, function () {
  "use strict";
  const STORAGE_KEYS = Object.freeze({ hapticsEnabled: "vydno.haptics.enabled" });
  const VIBRATION_PATTERNS = Object.freeze({
    selection: 8,
    light: 12,
    medium: 24,
    success: Object.freeze([18, 24, 28]),
    error: Object.freeze([35, 30, 35]),
  });

  function readBoolean(storage, key, fallback) {
    if (!storage || typeof storage.getItem !== "function") return fallback;
    try {
      const value = storage.getItem(key);
      if (value === "true") return true;
      if (value === "false") return false;
    } catch (_error) {
      return fallback;
    }
    return fallback;
  }

  function writeBoolean(storage, key, value) {
    if (!storage || typeof storage.setItem !== "function") return;
    try {
      storage.setItem(key, value ? "true" : "false");
    } catch (_error) {
      // Storage is optional; private browsing must not affect product flows.
    }
  }

  function createHapticManager(options) {
    const config = options || {};
    const documentRef = config.document || null;
    const storage = config.storage || null;
    const navigatorRef = config.navigator || null;
    const telegramHaptics = config.telegramHaptics || null;
    const now = typeof config.now === "function" ? config.now : Date.now;
    const settings = { hapticsEnabled: readBoolean(storage, STORAGE_KEYS.hapticsEnabled, true) };
    const consumedEventKeys = new Set();
    const eventKeyOrder = [];
    const lastTriggeredAt = {};
    function rememberEventKey(eventKey) {
      const key = String(eventKey || "").trim();
      if (!key) return true;
      if (consumedEventKeys.has(key)) return false;
      consumedEventKeys.add(key);
      eventKeyOrder.push(key);
      if (eventKeyOrder.length > 256) consumedEventKeys.delete(eventKeyOrder.shift());
      return true;
    }

    function triggerHaptic(intent) {
      if (!settings.hapticsEnabled || !intent) return false;
      try {
        if (telegramHaptics) {
          if ((intent === "success" || intent === "error") && typeof telegramHaptics.notificationOccurred === "function") {
            telegramHaptics.notificationOccurred(intent);
            return true;
          }
          if (intent === "selection" && typeof telegramHaptics.selectionChanged === "function") {
            telegramHaptics.selectionChanged();
            return true;
          }
          if (typeof telegramHaptics.impactOccurred === "function") {
            telegramHaptics.impactOccurred(intent === "medium" ? "medium" : "light");
            return true;
          }
        }
        if (navigatorRef && typeof navigatorRef.vibrate === "function") {
          return navigatorRef.vibrate(VIBRATION_PATTERNS[intent] || VIBRATION_PATTERNS.light) !== false;
        }
      } catch (_error) {
        return false;
      }
      return false;
    }

    function trigger(intent, options) {
      if (!VIBRATION_PATTERNS[intent] || !settings.hapticsEnabled || documentRef && documentRef.hidden) return false;
      if (!rememberEventKey(options && options.eventKey)) return false;
      const timestamp = Number(now());
      if (lastTriggeredAt[intent] !== undefined && timestamp - lastTriggeredAt[intent] < 180) return false;
      lastTriggeredAt[intent] = timestamp;
      return triggerHaptic(intent);
    }
    function syncControls() {
      if (!documentRef || typeof documentRef.getElementById !== "function") return;
      const control = documentRef.getElementById("hapticsEnabledSetting");
      if (control) control.checked = settings.hapticsEnabled;
    }
    function setHapticsEnabled(value) {
      settings.hapticsEnabled = Boolean(value);
      writeBoolean(storage, STORAGE_KEYS.hapticsEnabled, settings.hapticsEnabled);
      syncControls();
      return settings.hapticsEnabled;
    }

    function getSettings() { return { hapticsEnabled: settings.hapticsEnabled }; }
    if (config.autoBind !== false && documentRef) {
      syncControls();
      const control = typeof documentRef.getElementById === "function" && documentRef.getElementById("hapticsEnabledSetting");
      if (control) control.addEventListener("change", function () { setHapticsEnabled(control.checked); });
      if (typeof documentRef.addEventListener === "function") {
        documentRef.addEventListener("pointerdown", function (event) {
          let target = event && event.target;
          target = target && typeof target.closest === "function" && target.closest("button, [role='button'], a[href]");
          if (!target || target.disabled || target.getAttribute && target.getAttribute("aria-disabled") === "true") return;
          trigger("selection");
        }, { passive: true });
        documentRef.addEventListener("vydno:achievement-celebration", function (event) {
          const detail = event && event.detail || {};
          const id = Number(detail.notificationId || detail.notification_id || 0);
          if (Number.isSafeInteger(id) && id > 0) trigger("success", { eventKey: "achievement:" + id });
        });
      }
    }
    return Object.freeze({ trigger: trigger, setHapticsEnabled: setHapticsEnabled, getSettings: getSettings });
  }
  return Object.freeze({ STORAGE_KEYS: STORAGE_KEYS, createHapticManager: createHapticManager });
});
