window.__baluffoModuleLoading = true;
console.log("[baluffo] frontend/shared/local-data/app-client.js: module script loading...");

import {
  awaitDesktopBootstrap,
  getBridgeBootstrapStats,
  initDesktopLocalDataClient
} from "./desktop-client.js";
import { bootBridgeLocalData } from "./bridge-boot.js";
import {
  resolveBridgeLocalDataMode,
  resolveDesktopRuntimeMode,
  resolveRuntimeMode
} from "./runtime-context.js";
import {
  bindStartupProbeErrorHandlers,
  resolveStartupProbePage
} from "../../../probes/startup-probe.js";

// The development dispatcher. The shipped pages do not use it: the container
// build boots `app-client.container.js` and the desktop build boots
// `app-client.desktop.js`. Repo pages need a local bridge (`?desktop=1`) because
// browser-local storage mode was removed.
try {
  bindStartupProbeErrorHandlers();
  window.__baluffoInitErrors = window.__baluffoInitErrors || [];
  window.__baluffoRuntimeMode = resolveRuntimeMode();
  window.__baluffoDesktopMode = resolveDesktopRuntimeMode();
  window.__baluffoBridgeLocalDataMode = resolveBridgeLocalDataMode();
} catch (err) {
  console.error("[baluffo] Error in frontend/shared/local-data/app-client.js:", err);
}

if (window.__baluffoBridgeLocalDataMode) {
  const enableDesktopLifecycle = Boolean(window.__baluffoDesktopMode);
  bootBridgeLocalData({
    page: resolveStartupProbePage(),
    localData: {
      init: () => initDesktopLocalDataClient({ enableLifecycle: enableDesktopLifecycle }),
      awaitBootstrap: () => awaitDesktopBootstrap({ enableLifecycle: enableDesktopLifecycle }),
      getStats: getBridgeBootstrapStats
    }
  });
} else {
  const message =
    "[baluffo] Browser-local mode was removed. Start the local bridge and open this page with ?desktop=1&bridgePort=8877&bridgeHost=127.0.0.1.";
  console.error(message);
  window.__baluffoInitErrors.push(new Error(message));
}
