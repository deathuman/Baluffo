function supportBundleFilename(installId, now = new Date()) {
  const short = String(installId || "").replace(/[^a-z0-9]/gi, "").slice(-8) || "install";
  const stamp = now.toISOString().replace(/[-:]/g, "").replace(/\.\d{3}Z$/, "Z");
  return `baluffo-support-${short}-${stamp}.zip`;
}

function downloadBlob(filename, blob) {
  const url = URL.createObjectURL(blob);
  const anchor = document.createElement("a");
  anchor.href = url;
  anchor.download = filename;
  anchor.rel = "noopener";
  document.body.appendChild(anchor);
  try {
    anchor.click();
  } finally {
    anchor.remove();
    setTimeout(() => URL.revokeObjectURL(url), 0);
  }
}

export function createSupportBundleController({
  refs,
  getBridge,
  showToast,
  logAdminError,
  now = () => new Date(),
  saveBlob = downloadBlob
}) {
  let bound = false;
  let busy = false;
  let installId = "";

  function setIdentity(app = {}) {
    installId = String(app?.installId || "").trim();
    const dataDir = String(app?.dataDir || "").trim();
    const row = refs.adminInstallIdentityEl;
    const installEl = refs.adminInstallIdEl;
    const pathEl = refs.adminDataPathEl;
    const separatorEl = refs.adminInstallSeparatorEl;
    if (row) row.hidden = !installId && !dataDir;
    if (installEl) {
      installEl.hidden = !installId;
      installEl.textContent = installId ? `Install …${installId.slice(-8)}` : "";
      installEl.title = installId;
    }
    if (pathEl) {
      pathEl.hidden = !dataDir;
      pathEl.textContent = dataDir;
      pathEl.title = dataDir;
    }
    if (separatorEl) separatorEl.hidden = !installId || !dataDir;
  }

  async function download() {
    if (busy) return;
    const button = refs.adminSupportBundleBtnEl;
    const label = button?.textContent || "Download support bundle";
    busy = true;
    if (button) {
      button.disabled = true;
      button.setAttribute("aria-busy", "true");
      button.textContent = "Preparing…";
    }
    try {
      const blob = await getBridge("/ops/support-bundle", {
        responseType: "blob",
        timeoutMs: 30000,
        affectsReachability: false
      });
      saveBlob(supportBundleFilename(installId, now()), blob);
      showToast("Support bundle downloaded", "success");
    } catch (err) {
      logAdminError("Support bundle download failed.", err);
      showToast("Could not build support bundle", "error");
    } finally {
      busy = false;
      if (button) {
        button.disabled = false;
        button.removeAttribute("aria-busy");
        button.textContent = label;
      }
    }
  }

  function init() {
    if (bound) return;
    bound = true;
    refs.adminSupportBundleBtnEl?.addEventListener("click", download);
  }

  return { init, setIdentity, download };
}
