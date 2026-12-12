import { initializeApp } from "https://www.gstatic.com/firebasejs/10.12.2/firebase-app.js";
import {
  getFirestore,
  collection,
  doc,
  setDoc,
  addDoc,
  deleteDoc,
  getDoc,
  getDocs,
  onSnapshot,
  query,
  where,
  orderBy,
  limit,
  serverTimestamp
} from "https://www.gstatic.com/firebasejs/10.12.2/firebase-firestore.js";

import {
  APS,
  SHIFTS,
  DEFAULT_CHECKPOINTS,
  DEFAULT_MEMBERS,
  removeVietnameseTones,
  getShiftFromDate,
  formatDateYMD,
  formatDateTimeVN,
  haversineMeters,
  analyzeImageBrightness,
  isZaloInAppBrowser
} from "./data.js";

// ======================================================================
// CONFIG & STATE
// ======================================================================
function getEffectiveFirebaseConfig() {
  if (window.FIREBASE_CONFIG && window.FIREBASE_CONFIG.apiKey) {
    return window.FIREBASE_CONFIG;
  }
  try {
    const saved = JSON.parse(localStorage.getItem("cax_firebase_config") || "null");
    if (saved && saved.apiKey) return saved;
  } catch (_) {}
  return null;
}

const fbConfig = getEffectiveFirebaseConfig();
const useFirebase = Boolean(fbConfig && fbConfig.apiKey);
let db = null;
let unsubscribeLogs = null;
let deferredInstallPrompt = null;

const state = {
  members: [],
  checkpoints: [],
  logs: [],
  adminPin: "1234",
  currentGPS: null, // { lat, lng, accuracy }
  capturedPhoto: null,
  photoBrightness: 128,
  facingMode: "environment",
  stream: null,
  lockedChotId: null,
  manualCheckpointSelected: false,
  gpsWatchId: null
};

// ======================================================================
// PWA & NETWORK STATUS
// ======================================================================
if ("serviceWorker" in navigator) {
  navigator.serviceWorker.register("./sw.js").catch(() => {});
}

window.addEventListener("beforeinstallprompt", e => {
  e.preventDefault();
  deferredInstallPrompt = e;
  document.getElementById("btn-install-pwa")?.classList.remove("hidden-el");
});

window.installPWA = async function () {
  if (!deferredInstallPrompt) return;
  deferredInstallPrompt.prompt();
  await deferredInstallPrompt.userChoice;
  deferredInstallPrompt = null;
  document.getElementById("btn-install-pwa")?.classList.add("hidden-el");
};

function updateNetworkUI() {
  const pill = document.getElementById("net-status-pill");
  if (!pill) return;
  if (navigator.onLine) {
    pill.textContent = "Online";
    pill.className = "text-[10px] font-bold px-2 py-1 rounded-full bg-emerald-500/25 text-emerald-200";
    syncOfflineQueue(false);
  } else {
    pill.textContent = "Offline";
    pill.className = "text-[10px] font-bold px-2 py-1 rounded-full bg-amber-500/30 text-amber-200";
  }
}

window.addEventListener("online", updateNetworkUI);
window.addEventListener("offline", updateNetworkUI);

// ======================================================================
// DEVICE ID & INIT UI
// ======================================================================
function getDeviceId() {
  let id = localStorage.getItem("cax_phulam_device_id");
  if (!id) {
    id = "DEV-" + Math.random().toString(36).substring(2, 10).toUpperCase();
    localStorage.setItem("cax_phulam_device_id", id);
  }
  return id;
}

function mountLogos() {
  const tpl = document.getElementById("cand-logo-tpl");
  ["home-logo", "user-logo", "admin-logo"].forEach(id => {
    const el = document.getElementById(id);
    if (el) {
      el.innerHTML = "";
      const clone = tpl.content.cloneNode(true);
      if (id !== "home-logo") {
        const media = clone.querySelector("img, svg");
        if (media) media.setAttribute("class", "w-full h-full object-contain");
      }
      el.appendChild(clone);
    }
  });
}

function populateSelects() {
  ["user-ap-filter", "admin-mem-ap-filter", "qa-ap", "mem-ap"].forEach(id => {
    const sel = document.getElementById(id);
    if (!sel) return;
    APS.forEach(ap => {
      const opt = document.createElement("option");
      opt.value = ap;
      opt.textContent = ap;
      sel.appendChild(opt);
    });
  });

  const filterShift = document.getElementById("filter-shift");
  const matrixShift = document.getElementById("matrix-shift");
  SHIFTS.forEach(s => {
    if (filterShift) {
      const opt = document.createElement("option");
      opt.value = s.id;
      opt.textContent = s.label;
      filterShift.appendChild(opt);
    }
    if (matrixShift) {
      const opt = document.createElement("option");
      opt.value = s.id;
      opt.textContent = s.label;
      matrixShift.appendChild(opt);
    }
  });

  if (isZaloInAppBrowser()) {
    document.getElementById("zalo-warning")?.classList.remove("hidden-el");
  }
}

// ======================================================================
// STORAGE ABSTRACTION (FIREBASE + LOCAL FALLBACK)
// ======================================================================
function saveLocal() {
  if (useFirebase) return;
  try {
    localStorage.setItem("cax_checkpoints", JSON.stringify(state.checkpoints));
    localStorage.setItem("cax_members", JSON.stringify(state.members));
    localStorage.setItem("cax_logs", JSON.stringify(state.logs.map(({ dateObj, ...rest }) => rest)));
    localStorage.setItem("cax_pin", state.adminPin);
  } catch (e) {
    // Nếu đầy LocalStorage do ảnh cũ, tự động giữ 50 bản ghi gần nhất
    if (state.logs.length > 50) {
      state.logs = state.logs.slice(0, 50);
      try {
        localStorage.setItem("cax_logs", JSON.stringify(state.logs.map(({ dateObj, ...rest }) => rest)));
      } catch (_) {}
    }
  }
}

function subscribeFirebaseLogs(fromDate, toDate) {
  if (!useFirebase || !db) return;
  if (unsubscribeLogs) {
    unsubscribeLogs();
    unsubscribeLogs = null;
  }

  let q;
  if (fromDate && toDate) {
    q = query(
      collection(db, "logs"),
      where("dateYMD", ">=", fromDate),
      where("dateYMD", "<=", toDate),
      orderBy("dateYMD", "desc")
    );
  } else if (fromDate) {
    q = query(
      collection(db, "logs"),
      where("dateYMD", ">=", fromDate),
      orderBy("dateYMD", "desc")
    );
  } else {
    q = query(collection(db, "logs"), orderBy("serverTime", "desc"), limit(300));
  }

  unsubscribeLogs = onSnapshot(q, snap => {
    state.logs = snap.docs
      .map(d => {
        const data = d.data();
        const dt =
          data.serverTime && data.serverTime.toDate
            ? data.serverTime.toDate()
            : new Date(data.clientIso || Date.now());
        return { id: d.id, ...data, dateObj: dt };
      })
      .sort((a, b) => b.dateObj - a.dateObj);
    renderAdminLogs();
    renderDutyMatrix();
  });
}

async function initData() {
  const badge = document.getElementById("db-mode-badge");
  const fbInput = document.getElementById("firebase-config-input");
  if (fbInput && fbConfig) {
    fbInput.value = JSON.stringify(fbConfig, null, 2);
  }

  if (useFirebase) {
    const app = initializeApp(fbConfig);
    db = getFirestore(app);
    badge.textContent = "TRỰC TUYẾN (FIREBASE)";
    badge.classList.add("bg-emerald-500/30", "text-emerald-200");

    try {
      const pinSnap = await getDoc(doc(db, "settings", "security"));
      if (pinSnap.exists() && pinSnap.data().adminPin) {
        state.adminPin = pinSnap.data().adminPin;
      }

      const cpSnap = await getDocs(collection(db, "checkpoints"));
      if (cpSnap.empty) {
        for (const cp of DEFAULT_CHECKPOINTS) {
          await setDoc(doc(db, "checkpoints", cp.id), cp);
        }
      }

      const memSnap = await getDocs(collection(db, "members"));
      if (memSnap.empty) {
        for (const m of DEFAULT_MEMBERS) {
          await setDoc(doc(db, "members", m.id), m);
        }
      }
    } catch (err) {
      console.error("Firebase init error:", err);
    }

    // Đợi nạp checkpoints & members lần đầu xong rồi mới mở UI
    await new Promise(resolve => {
      let cpLoaded = false;
      let memLoaded = false;
      onSnapshot(collection(db, "checkpoints"), snap => {
        state.checkpoints = snap.docs.map(d => ({ id: d.id, ...d.data() }));
        renderCheckpointsUI();
        if (state.lockedChotId) {
          const sel = document.getElementById("user-checkpoint-select");
          if (sel) sel.value = state.lockedChotId;
        }
        if (!cpLoaded) {
          cpLoaded = true;
          if (memLoaded) resolve();
        }
      });
      onSnapshot(collection(db, "members"), snap => {
        state.members = snap.docs
          .map(d => ({ id: d.id, ...d.data() }))
          .sort((a, b) => a.id.localeCompare(b.id));
        document.getElementById("member-count-badge").textContent = state.members.length;
        renderUserMemberOptions();
        renderRememberedCard();
        renderAdminMembers();
        if (!memLoaded) {
          memLoaded = true;
          if (cpLoaded) resolve();
        }
      });
    });

    const today = formatDateYMD(new Date());
    subscribeFirebaseLogs(today, today);
  } else {
    badge.textContent = "CHẾ ĐỘ CỤC BỘ";
    badge.classList.add("bg-amber-500/30", "text-amber-200");
    state.adminPin = localStorage.getItem("cax_pin") || "1234";
    state.checkpoints =
      JSON.parse(localStorage.getItem("cax_checkpoints") || "null") || [...DEFAULT_CHECKPOINTS];
    state.members =
      JSON.parse(localStorage.getItem("cax_members") || "null") || [...DEFAULT_MEMBERS];
    const rawLogs = JSON.parse(localStorage.getItem("cax_logs") || "[]");
    state.logs = rawLogs.map(l => ({ ...l, dateObj: new Date(l.clientIso) }));
    document.getElementById("member-count-badge").textContent = state.members.length;
    renderCheckpointsUI();
    renderUserMemberOptions();
    renderRememberedCard();
    renderAdminMembers();
    renderAdminLogs();
  }
  updateOfflineQueueUI();
}

// ======================================================================
// NAVIGATION
// ======================================================================
window.goHome = function () {
  stopCamera();
  stopGPSWatch();
  document.getElementById("view-home").classList.remove("hidden-el");
  document.getElementById("view-user").classList.add("hidden-el");
  document.getElementById("view-admin").classList.add("hidden-el");
};

window.openUserApp = function (lockedChotId = null) {
  state.lockedChotId = lockedChotId;
  document.getElementById("view-home").classList.add("hidden-el");
  document.getElementById("view-admin").classList.add("hidden-el");
  document.getElementById("view-user").classList.remove("hidden-el");
  document.getElementById("user-shift-badge").textContent = "Ca " + getShiftFromDate(new Date());
  const sel = document.getElementById("user-checkpoint-select");
  if (lockedChotId) {
    document.getElementById("btn-user-back").classList.add("hidden-el");
    sel.value = lockedChotId;
    sel.disabled = true;
  } else {
    document.getElementById("btn-user-back").classList.remove("hidden-el");
    sel.disabled = false;
  }
  renderRememberedCard();
  refreshGPS();
};

window.openAdminPin = function () {
  document.getElementById("pin-input").value = "";
  document.getElementById("pin-error").classList.add("hidden-el");
  document.getElementById("modal-pin").classList.remove("hidden-el");
  setTimeout(() => document.getElementById("pin-input").focus(), 100);
};

window.closeAdminPin = function () {
  document.getElementById("modal-pin").classList.add("hidden-el");
};

window.verifyPin = function () {
  const val = document.getElementById("pin-input").value.trim();
  if (val === state.adminPin) {
    closeAdminPin();
    document.getElementById("view-home").classList.add("hidden-el");
    document.getElementById("view-user").classList.add("hidden-el");
    document.getElementById("view-admin").classList.remove("hidden-el");
    const now = new Date();
    document.getElementById("matrix-date").value = formatDateYMD(now);
    document.getElementById("matrix-shift").value = getShiftFromDate(now);
    setDatePreset("today");
    renderDutyMatrix();
  } else {
    document.getElementById("pin-error").classList.remove("hidden-el");
  }
};

window.switchAdminTab = function (tab) {
  ["logs", "checkpoints", "members", "settings"].forEach(t => {
    document.getElementById("admin-tab-" + t).classList.toggle("hidden-el", t !== tab);
    const btn = document.getElementById("tab-btn-" + t);
    btn.className =
      t === tab
        ? "px-3 py-2 rounded-lg text-xs font-bold bg-amber-400 text-slate-900"
        : "px-3 py-2 rounded-lg text-xs font-bold bg-white/10 hover:bg-white/20";
  });
};

window.copyCurrentUrl = function () {
  navigator.clipboard.writeText(window.location.href).then(() => {
    alert("Đã sao chép đường dẫn! Hãy mở Chrome hoặc Safari và dán vào thanh địa chỉ.");
  });
};

// ======================================================================
// SMART GPS (HIGH ACCURACY + NETWORK FALLBACK + CLEAR ERROR REASON)
// ======================================================================
function stopGPSWatch() {
  if (state.gpsWatchId !== null && navigator.geolocation) {
    navigator.geolocation.clearWatch(state.gpsWatchId);
    state.gpsWatchId = null;
  }
}

function getSmartPosition(onSuccess, onError) {
  if (!navigator.geolocation) {
    onError({ code: 0, message: "Thiết bị/trình duyệt không hỗ trợ GPS." });
    return;
  }
  navigator.geolocation.getCurrentPosition(
    onSuccess,
    err => {
      if (err.code === 2 || err.code === 3) {
        navigator.geolocation.getCurrentPosition(onSuccess, onError, {
          enableHighAccuracy: false,
          timeout: 15000,
          maximumAge: 60000
        });
      } else {
        onError(err);
      }
    },
    { enableHighAccuracy: true, timeout: 20000, maximumAge: 15000 }
  );
}

function getGPSErrorMessage(err) {
  if (err?.code === 1) {
    return "Chưa cấp quyền Vị trí (bấm ổ khóa 🔒 cạnh thanh địa chỉ → Cho phép Vị trí)";
  }
  if (err?.code === 2) {
    return "Thiết bị đang tắt Dịch vụ Vị trí (Location) hoặc máy tính không có GPS";
  }
  if (err?.code === 3) {
    return "Hết thời gian chờ tín hiệu GPS — hãy ra chỗ thoáng hoặc thử lại";
  }
  return err?.message || "Không lấy được tọa độ GPS";
}

function applyGPSFix(pos) {
  state.currentGPS = {
    lat: pos.coords.latitude,
    lng: pos.coords.longitude,
    accuracy: Math.round(pos.coords.accuracy || 0)
  };
  if (!state.lockedChotId && !state.manualCheckpointSelected && state.checkpoints.length > 1) {
    let bestCp = state.checkpoints[0];
    let bestDist = Infinity;
    state.checkpoints.forEach(c => {
      const d = haversineMeters(state.currentGPS.lat, state.currentGPS.lng, c.lat, c.lng);
      if (d < bestDist) {
        bestDist = d;
        bestCp = c;
      }
    });
    const sel = document.getElementById("user-checkpoint-select");
    if (sel && bestCp) sel.value = bestCp.id;
  }
  updateGPSBadge();
}

window.refreshGPS = function () {
  const el = document.getElementById("user-gps-status");
  el.innerHTML = '<span>📡 Đang bắt sóng GPS...</span>';
  stopGPSWatch();
  if (!navigator.geolocation) {
    el.innerHTML = '<span class="text-red-600">Thiết bị không hỗ trợ GPS</span>';
    return;
  }
  // Dùng watchPosition để GPS liên tục cải thiện độ chính xác trên điện thoại
  state.gpsWatchId = navigator.geolocation.watchPosition(
    pos => applyGPSFix(pos),
    err => {
      if (err.code === 2 || err.code === 3) {
        // Fallback sang định vị mạng/Wi-Fi nếu GPS vệ tinh yếu
        navigator.geolocation.getCurrentPosition(
          pos => applyGPSFix(pos),
          err2 => {
            el.innerHTML = `<span class="text-amber-700">⚠️ ${getGPSErrorMessage(err2)}</span><button onclick="refreshGPS()" class="text-xs text-blue-700 underline font-bold shrink-0">Thử lại</button>`;
          },
          { enableHighAccuracy: false, timeout: 15000, maximumAge: 60000 }
        );
      } else {
        el.innerHTML = `<span class="text-amber-700">⚠️ ${getGPSErrorMessage(err)}</span><button onclick="refreshGPS()" class="text-xs text-blue-700 underline font-bold shrink-0">Thử lại</button>`;
      }
    },
    { enableHighAccuracy: true, timeout: 25000, maximumAge: 15000 }
  );
};

function updateGPSBadge() {
  const el = document.getElementById("user-gps-status");
  const cpId = document.getElementById("user-checkpoint-select").value;
  const cp = state.checkpoints.find(c => c.id === cpId) || state.checkpoints[0];
  if (!state.currentGPS || !cp) return;
  const dist = haversineMeters(state.currentGPS.lat, state.currentGPS.lng, cp.lat, cp.lng);
  const acc = state.currentGPS.accuracy;

  if (acc > 100) {
    el.innerHTML = `<span class="text-amber-700">📶 GPS yếu (sai số ±${acc}m, cách ${dist}m). Hãy ra chỗ thoáng!</span><button onclick="refreshGPS()" class="text-xs text-blue-700 underline font-bold shrink-0">Lấy lại</button>`;
  } else if (dist <= cp.radius) {
    el.innerHTML = `<span class="text-emerald-700">✅ Đúng điểm trực (cách ${dist}m • ±${acc}m)</span><button onclick="refreshGPS()" class="text-xs text-blue-700 underline font-bold shrink-0">Cập nhật</button>`;
  } else {
    el.innerHTML = `<span class="text-red-600">⚠️ Ngoài phạm vi chốt (cách ${dist}m / cho phép ${cp.radius}m)</span><button onclick="refreshGPS()" class="text-xs text-blue-700 underline font-bold shrink-0">Lấy lại</button>`;
  }
}
document.getElementById("user-checkpoint-select").addEventListener("change", () => {
  state.manualCheckpointSelected = true;
  updateGPSBadge();
});

// ======================================================================
// MEMBER SELECTION (1-TAP CARD + ACCENT-INSENSITIVE SEARCH)
// ======================================================================
function renderRememberedCard() {
  const rememberedId = localStorage.getItem("cax_remembered_member");
  const mem = state.members.find(m => m.id === rememberedId);
  const card = document.getElementById("user-remembered-card");
  const picker = document.getElementById("user-member-picker");
  if (mem) {
    document.getElementById("remembered-name").textContent = mem.name;
    document.getElementById("remembered-meta").textContent = `${mem.role} • ${mem.ap} (${mem.dob})`;
    card.classList.remove("hidden-el");
    picker.classList.add("hidden-el");
    const sel = document.getElementById("user-member-select");
    if (sel) sel.value = mem.id;
  } else {
    card.classList.add("hidden-el");
    picker.classList.remove("hidden-el");
  }
}

window.showMemberPicker = function () {
  document.getElementById("user-remembered-card").classList.add("hidden-el");
  document.getElementById("user-member-picker").classList.remove("hidden-el");
  document.getElementById("user-search-member").focus();
};

window.renderUserMemberOptions = function () {
  const ap = document.getElementById("user-ap-filter").value;
  const q = removeVietnameseTones(document.getElementById("user-search-member").value);
  const sel = document.getElementById("user-member-select");
  const remembered = localStorage.getItem("cax_remembered_member");
  const list = state.members.filter(
    m => (!ap || m.ap === ap) && (!q || removeVietnameseTones(m.name).includes(q))
  );
  sel.innerHTML = "";
  const placeholder = document.createElement("option");
  placeholder.value = "";
  placeholder.textContent = list.length
    ? `-- Chọn đồng chí (${list.length}) --`
    : "-- Không tìm thấy đồng chí nào --";
  sel.appendChild(placeholder);
  list.forEach(m => {
    const opt = document.createElement("option");
    opt.value = m.id;
    opt.textContent = `${m.name} (${m.dob}) - ${m.ap}`;
    sel.appendChild(opt);
  });
  if (remembered && !q && list.some(m => m.id === remembered)) {
    sel.value = remembered;
  }
};

window.onSelectMemberChange = function () {
  const val = document.getElementById("user-member-select").value;
  if (val) {
    localStorage.setItem("cax_remembered_member", val);
    renderRememberedCard();
  }
};

window.toggleQuickAddMember = function () {
  document.getElementById("quick-add-box").classList.toggle("hidden-el");
};

window.toggleSubCheckin = function () {
  const checked = document.getElementById("user-sub-toggle").checked;
  document.getElementById("user-sub-box").classList.toggle("hidden-el", !checked);
  if (checked) {
    renderSubMemberOptions();
  }
};

window.renderSubMemberOptions = function () {
  const sel = document.getElementById("user-sub-select");
  if (!sel) return;
  const q = removeVietnameseTones(document.getElementById("user-sub-search")?.value || "");
  const curId = document.getElementById("user-member-select")?.value;
  const list = state.members.filter(
    m => m.id !== curId && (!q || removeVietnameseTones(m.name).includes(q))
  );
  sel.innerHTML = "";
  const ph = document.createElement("option");
  ph.value = "";
  ph.textContent = list.length
    ? `-- Chọn đ/c được trực thay (${list.length}) --`
    : "-- Không tìm thấy đồng chí --";
  sel.appendChild(ph);
  list.forEach(m => {
    const opt = document.createElement("option");
    opt.value = m.id;
    opt.textContent = `${m.name} (${m.dob}) - ${m.ap}`;
    sel.appendChild(opt);
  });
};

window.submitQuickAddMember = async function () {
  const name = document.getElementById("qa-name").value.trim();
  const dob = document.getElementById("qa-dob").value.trim() || "---";
  const ap = document.getElementById("qa-ap").value;
  if (!name) return alert("Vui lòng nhập họ và tên.");
  const newMem = { id: "m_" + Date.now(), name, dob, role: "Tổ viên", ap };
  if (useFirebase) {
    await setDoc(doc(db, "members", newMem.id), newMem);
  } else {
    state.members.push(newMem);
    saveLocal();
    document.getElementById("member-count-badge").textContent = state.members.length;
    renderAdminMembers();
  }
  localStorage.setItem("cax_remembered_member", newMem.id);
  document.getElementById("qa-name").value = "";
  document.getElementById("qa-dob").value = "";
  toggleQuickAddMember();
  renderUserMemberOptions();
  renderRememberedCard();
};

// ======================================================================
// CAMERA, WATERMARK & BRIGHTNESS CHECK (WEBRTC + NATIVE FALLBACK)
// ======================================================================
function stopCamera() {
  if (state.stream) {
    state.stream.getTracks().forEach(t => t.stop());
    state.stream = null;
  }
}

function drawWatermarkOnCanvas(sourceEl, srcW, srcH) {
  const canvas = document.createElement("canvas");
  const w = 640;
  const h = Math.round((srcH / (srcW || 1)) * w) || 480;
  canvas.width = w;
  canvas.height = h;
  const ctx = canvas.getContext("2d");
  ctx.drawImage(sourceEl, 0, 0, w, h);

  const brightness = analyzeImageBrightness(ctx, w, h);
  state.photoBrightness = brightness;

  const cp =
    state.checkpoints.find(c => c.id === document.getElementById("user-checkpoint-select").value) ||
    state.checkpoints[0];
  const mem = state.members.find(m => m.id === document.getElementById("user-member-select").value);
  const dist =
    state.currentGPS && cp
      ? haversineMeters(state.currentGPS.lat, state.currentGPS.lng, cp.lat, cp.lng)
      : -1;
  const nowStr = formatDateTimeVN(new Date());

  const subOn = document.getElementById("user-sub-toggle")?.checked;
  const subMem = subOn
    ? state.members.find(m => m.id === document.getElementById("user-sub-select")?.value)
    : null;
  const subTxt = subMem ? ` (Thay ${subMem.name})` : "";

  ctx.fillStyle = "rgba(15, 37, 68, 0.82)";
  ctx.fillRect(0, h - 84, w, 84);
  ctx.fillStyle = "#facc15";
  ctx.font = "bold 19px sans-serif";
  ctx.fillText(`CAX PHÚ LÂM • ${cp ? cp.name : ""}`, 14, h - 56);
  ctx.fillStyle = "#ffffff";
  ctx.font = "16px sans-serif";
  ctx.fillText(`Đ/c: ${mem ? mem.name : ""}${subTxt} | ${nowStr}`, 14, h - 30);
  ctx.font = "13px sans-serif";
  const gpsTxt =
    dist >= 0
      ? `Cách chốt ${dist}m (±${state.currentGPS.accuracy}m) • ${state.currentGPS.lat.toFixed(5)}, ${state.currentGPS.lng.toFixed(5)}`
      : "Chưa có GPS";
  ctx.fillText(`GPS: ${gpsTxt} | Ca ${getShiftFromDate(new Date())}`, 14, h - 9);

  return canvas.toDataURL("image/jpeg", 0.58);
}

function showCapturedPreview(dataUrl) {
  state.capturedPhoto = dataUrl;
  stopCamera();
  document.getElementById("camera-container").classList.add("hidden-el");
  document.getElementById("camera-action-buttons").classList.add("hidden-el");
  document.getElementById("photo-preview").src = dataUrl;
  document.getElementById("photo-preview-box").classList.remove("hidden-el");
  const submitBtn = document.getElementById("btn-submit-checkin");
  submitBtn.classList.remove("hidden-el");
  document
    .getElementById("photo-dark-warning")
    .classList.toggle("hidden-el", state.photoBrightness >= 22);
  setTimeout(() => submitBtn.scrollIntoView({ behavior: "smooth", block: "center" }), 120);
}

window.smartOpenCamera = function () {
  const isMobile = /Android|iPhone|iPad|iPod|Mobi/i.test(navigator.userAgent || "");
  if (isMobile) {
    triggerNativeCamera();
  } else {
    openCamera();
  }
};

window.openCamera = async function () {
  stopCamera();
  document.getElementById("camera-action-buttons").classList.add("hidden-el");
  document.getElementById("photo-preview-box").classList.add("hidden-el");
  document.getElementById("btn-submit-checkin").classList.add("hidden-el");
  document.getElementById("camera-container").classList.remove("hidden-el");
  try {
    state.stream = await navigator.mediaDevices.getUserMedia({
      video: { facingMode: state.facingMode },
      audio: false
    });
    document.getElementById("camera-video").srcObject = state.stream;
  } catch (e) {
    document.getElementById("camera-container").classList.add("hidden-el");
    document.getElementById("camera-action-buttons").classList.remove("hidden-el");
    alert(
      "Trình duyệt chặn camera trực tiếp. Hệ thống sẽ mở Camera gốc của điện thoại để bạn chụp!"
    );
    triggerNativeCamera();
  }
};

window.switchCamera = function () {
  state.facingMode = state.facingMode === "user" ? "environment" : "user";
  openCamera();
};

window.capturePhoto = function () {
  const video = document.getElementById("camera-video");
  const dataUrl = drawWatermarkOnCanvas(video, video.videoWidth, video.videoHeight);
  showCapturedPreview(dataUrl);
};

window.triggerNativeCamera = function () {
  document.getElementById("native-camera-input").click();
};

window.handleNativePhoto = function (event) {
  const file = event.target.files?.[0];
  if (!file) return;
  const reader = new FileReader();
  reader.onload = e => {
    const img = new Image();
    img.onload = () => {
      const dataUrl = drawWatermarkOnCanvas(img, img.width, img.height);
      showCapturedPreview(dataUrl);
    };
    img.src = e.target.result;
  };
  reader.readAsDataURL(file);
  event.target.value = "";
};

// ======================================================================
// CHECK-IN & OFFLINE QUEUE
// ======================================================================
function getOfflineQueue() {
  try {
    return JSON.parse(localStorage.getItem("cax_offline_queue") || "[]");
  } catch (_) {
    return [];
  }
}

function setOfflineQueue(arr) {
  localStorage.setItem("cax_offline_queue", JSON.stringify(arr));
  updateOfflineQueueUI();
}

function updateOfflineQueueUI() {
  const q = getOfflineQueue();
  const bar = document.getElementById("offline-queue-bar");
  const cnt = document.getElementById("offline-queue-count");
  if (!bar || !cnt) return;
  cnt.textContent = q.length;
  bar.classList.toggle("hidden-el", q.length === 0);
}

window.syncOfflineQueue = async function (showToast = false) {
  if (!useFirebase || !navigator.onLine) return;
  const q = getOfflineQueue();
  if (!q.length) return;
  const remaining = [];
  let synced = 0;
  for (const item of q) {
    try {
      await addDoc(collection(db, "logs"), { ...item, serverTime: serverTimestamp() });
      synced++;
    } catch (_) {
      remaining.push(item);
    }
  }
  setOfflineQueue(remaining);
  if (showToast && synced > 0) {
    alert(`Đã đồng bộ ${synced} lượt điểm danh lên máy chủ!`);
  }
};

window.submitCheckin = async function () {
  const btn = document.getElementById("btn-submit-checkin");
  if (btn.disabled) return;

  const memId = document.getElementById("user-member-select").value;
  const cpId = document.getElementById("user-checkpoint-select").value;
  const mem = state.members.find(m => m.id === memId);
  const cp = state.checkpoints.find(c => c.id === cpId);
  if (!mem || !cp || !state.capturedPhoto) return alert("Thiếu thông tin đồng chí hoặc ảnh chụp.");

  const isSub = document.getElementById("user-sub-toggle")?.checked;
  const subId = isSub ? document.getElementById("user-sub-select")?.value : "";
  const subMem = subId ? state.members.find(m => m.id === subId) : null;
  if (isSub && !subMem) {
    return alert("Vui lòng chọn tên đồng chí được trực thay.");
  }

  localStorage.setItem("cax_remembered_member", mem.id);
  btn.disabled = true;
  btn.textContent = "⏳ Đang gửi dữ liệu...";

  try {
    const now = new Date();
    const dateYMD = formatDateYMD(now);
    const shift = getShiftFromDate(now);
    const deviceId = getDeviceId();
    const dist = state.currentGPS
      ? haversineMeters(state.currentGPS.lat, state.currentGPS.lng, cp.lat, cp.lng)
      : 9999;
    const accuracy = state.currentGPS ? state.currentGPS.accuracy : 9999;

    const dupLog = state.logs.find(
      l =>
        l.dateYMD === dateYMD &&
        l.shift === shift &&
        l.deviceId === deviceId &&
        l.memberId !== mem.id
    );

    let status = "valid";
    let note = "Hợp lệ";
    if (state.photoBrightness < 22) {
      status = "warning";
      note = "Ảnh chụp quá tối/bị che";
    }
    if (accuracy > 120 && dist > cp.radius) {
      status = "warning";
      note = `GPS yếu (±${accuracy}m), cách chốt ${dist}m`;
    } else if (dist > cp.radius) {
      status = "out_of_range";
      note = `Lệch vị trí (${dist}m > ${cp.radius}m)`;
    }
    if (dupLog) {
      status = "duplicate";
      note = `Trùng máy với đ/c ${dupLog.memberName} trong ca ${shift}`;
    }
    if (subMem) {
      note =
        status === "valid"
          ? `Trực thay cho đ/c ${subMem.name}`
          : `${note} • Trực thay đ/c ${subMem.name}`;
    }

    const payload = {
      memberId: mem.id,
      memberName: mem.name,
      memberAp: mem.ap,
      substituteForId: subMem ? subMem.id : null,
      substituteForName: subMem ? subMem.name : null,
      checkpointId: cp.id,
      checkpointName: cp.name,
      userLat: state.currentGPS ? Number(state.currentGPS.lat.toFixed(6)) : null,
      userLng: state.currentGPS ? Number(state.currentGPS.lng.toFixed(6)) : null,
      distance: dist,
      accuracy,
      status,
      note,
      shift,
      dateYMD,
      deviceId,
      photo: state.capturedPhoto,
      clientIso: now.toISOString()
    };

    let savedOffline = false;
    if (useFirebase) {
      if (!navigator.onLine) {
        const q = getOfflineQueue();
        q.push(payload);
        setOfflineQueue(q);
        savedOffline = true;
      } else {
        try {
          await addDoc(collection(db, "logs"), { ...payload, serverTime: serverTimestamp() });
        } catch (_) {
          const q = getOfflineQueue();
          q.push(payload);
          setOfflineQueue(q);
          savedOffline = true;
        }
      }
    } else {
      state.logs.unshift({ id: "log_" + Date.now(), ...payload, dateObj: now });
      saveLocal();
      renderAdminLogs();
      renderDutyMatrix();
    }

    document.getElementById("photo-preview-box").classList.add("hidden-el");
    document.getElementById("btn-submit-checkin").classList.add("hidden-el");
    document.getElementById("checkin-success").classList.remove("hidden-el");
    document.getElementById("success-title").textContent = savedOffline
      ? "ĐÃ LƯU TẠM (CHỜ MẠNG)"
      : "ĐÃ ĐIỂM DANH THÀNH CÔNG";
    document.getElementById("success-detail").textContent = `${mem.name} • ${cp.name} • Ca ${shift} (${formatDateTimeVN(now)})`;
  } finally {
    btn.disabled = false;
    btn.textContent = "✅ XÁC NHẬN GỬI ĐIỂM DANH";
  }
};

window.resetCheckinUI = function () {
  state.capturedPhoto = null;
  const subToggle = document.getElementById("user-sub-toggle");
  if (subToggle) {
    subToggle.checked = false;
    document.getElementById("user-sub-box")?.classList.add("hidden-el");
  }
  document.getElementById("checkin-success").classList.add("hidden-el");
  document.getElementById("camera-action-buttons").classList.remove("hidden-el");
  refreshGPS();
};

// ======================================================================
// ADMIN: DUTY MATRIX & LOGS
// ======================================================================
window.renderDutyMatrix = function () {
  const grid = document.getElementById("duty-matrix-grid");
  if (!grid) return;
  const dateVal = document.getElementById("matrix-date").value || formatDateYMD(new Date());
  const shiftVal = document.getElementById("matrix-shift").value || getShiftFromDate(new Date());

  grid.innerHTML = state.checkpoints
    .map(cp => {
      const hits = state.logs.filter(
        l =>
          (l.dateYMD || formatDateYMD(l.dateObj)) === dateVal &&
          l.shift === shiftVal &&
          l.checkpointId === cp.id
      );
      if (hits.length > 0) {
        const names = [...new Set(hits.map(h => h.memberName))].join(", ");
        return `<div class="bg-emerald-50 border border-emerald-300 rounded-xl p-3">
          <div class="flex items-center justify-between gap-2">
            <span class="text-xs font-extrabold text-emerald-900 truncate">${cp.name}</span>
            <span class="text-[10px] font-bold bg-emerald-600 text-white px-2 py-0.5 rounded-full shrink-0">Đã trực (${hits.length})</span>
          </div>
          <div class="text-[11px] font-semibold text-emerald-800 mt-1 truncate" title="${names}">${names}</div>
        </div>`;
      }
      return `<div class="bg-red-50 border border-red-200 rounded-xl p-3">
        <div class="flex items-center justify-between gap-2">
          <span class="text-xs font-extrabold text-red-900 truncate">${cp.name}</span>
          <span class="text-[10px] font-bold bg-red-600 text-white px-2 py-0.5 rounded-full shrink-0">Chưa trực</span>
        </div>
        <div class="text-[11px] text-red-700 mt-1">Chưa có lượt điểm danh trong ca này</div>
      </div>`;
    })
    .join("");
};

window.setDatePreset = function (preset) {
  const today = new Date();
  const fromEl = document.getElementById("filter-from");
  const toEl = document.getElementById("filter-to");
  if (preset === "today") {
    fromEl.value = formatDateYMD(today);
    toEl.value = formatDateYMD(today);
  } else if (preset === "7days") {
    const d = new Date();
    d.setDate(d.getDate() - 6);
    fromEl.value = formatDateYMD(d);
    toEl.value = formatDateYMD(today);
  } else if (preset === "month") {
    const d = new Date(today.getFullYear(), today.getMonth(), 1);
    fromEl.value = formatDateYMD(d);
    toEl.value = formatDateYMD(today);
  } else {
    fromEl.value = "";
    toEl.value = "";
  }
  onDateRangeChange();
};

window.onDateRangeChange = function () {
  const fFrom = document.getElementById("filter-from").value;
  const fTo = document.getElementById("filter-to").value;
  if (useFirebase) {
    subscribeFirebaseLogs(fFrom, fTo);
  } else {
    renderAdminLogs();
  }
};

function getFilteredLogs() {
  const fFrom = document.getElementById("filter-from").value;
  const fTo = document.getElementById("filter-to").value;
  const fShift = document.getElementById("filter-shift").value;
  const fCp = document.getElementById("filter-checkpoint").value;
  const fStatus = document.getElementById("filter-status").value;
  const fSearch = removeVietnameseTones(document.getElementById("filter-member-search").value);
  return state.logs.filter(l => {
    const d = l.dateYMD || formatDateYMD(l.dateObj);
    if (fFrom && d < fFrom) return false;
    if (fTo && d > fTo) return false;
    if (fShift && l.shift !== fShift) return false;
    if (fCp && l.checkpointId !== fCp) return false;
    if (fStatus && l.status !== fStatus) return false;
    if (fSearch && !removeVietnameseTones(l.memberName).includes(fSearch)) return false;
    return true;
  });
}

window.renderAdminLogs = function () {
  const list = getFilteredLogs();
  document.getElementById("stat-total").textContent = list.length;
  document.getElementById("stat-valid").textContent = list.filter(l => l.status === "valid").length;
  document.getElementById("stat-dup").textContent = list.filter(l => l.status === "duplicate").length;
  document.getElementById("stat-out").textContent = list.filter(
    l => l.status === "out_of_range" || l.status === "warning"
  ).length;

  const tbody = document.getElementById("admin-logs-tbody");
  const cardsEl = document.getElementById("admin-logs-cards");
  if (!list.length) {
    tbody.innerHTML =
      '<tr><td colspan="7" class="p-6 text-center text-slate-400 font-semibold">Chưa có lượt điểm danh nào trong khoảng thời gian đã chọn.</td></tr>';
    if (cardsEl) {
      cardsEl.innerHTML =
        '<div class="bg-white rounded-xl p-6 text-center text-slate-400 text-xs font-semibold border border-slate-200">Chưa có lượt điểm danh nào trong khoảng thời gian đã chọn.</div>';
    }
    return;
  }

  const enriched = list.map(l => {
    let badge = '<span class="px-2 py-0.5 rounded-full bg-emerald-100 text-emerald-800 font-bold">Hợp lệ</span>';
    if (l.status === "duplicate") {
      badge = `<span class="px-2 py-0.5 rounded-full bg-amber-100 text-amber-800 font-bold" title="${l.note}">Trùng máy</span>`;
    } else if (l.status === "out_of_range") {
      badge = `<span class="px-2 py-0.5 rounded-full bg-red-100 text-red-800 font-bold" title="${l.note}">Lệch vị trí</span>`;
    } else if (l.status === "warning") {
      badge = `<span class="px-2 py-0.5 rounded-full bg-orange-100 text-orange-800 font-bold" title="${l.note}">Cảnh báo</span>`;
    }
    const gpsInfo =
      l.distance >= 9999
        ? "N/A"
        : `${l.distance}m${l.accuracy && l.accuracy < 9999 ? ` (±${l.accuracy}m)` : ""}`;
    const mapLink =
      l.userLat && l.userLng
        ? `<div><a href="https://www.google.com/maps?q=${l.userLat},${l.userLng}" target="_blank" rel="noopener" class="text-[10px] font-bold underline ${
            l.status === "out_of_range" ? "text-red-600" : "text-blue-600"
          }">📍 ${l.userLat.toFixed(5)}, ${l.userLng.toFixed(5)}</a></div>`
        : "";
    return { l, badge, gpsInfo, mapLink };
  });

  tbody.innerHTML = enriched
    .map(
      ({ l, badge, gpsInfo, mapLink }) => `<tr class="hover:bg-slate-50">
        <td class="p-2.5 font-semibold">${formatDateTimeVN(l.dateObj)}</td>
        <td class="p-2.5"><span class="bg-blue-50 text-blue-800 px-2 py-0.5 rounded font-bold">${l.shift}</span></td>
        <td class="p-2.5"><div class="font-bold text-slate-900">${l.memberName}</div><div class="text-[11px] text-slate-500">${l.memberAp || ""}</div>${
          l.substituteForName
            ? `<div class="text-[10px] font-bold text-blue-700 mt-0.5">🔄 Trực thay: ${l.substituteForName}</div>`
            : ""
        }</td>
        <td class="p-2.5 font-semibold">${l.checkpointName}</td>
        <td class="p-2.5 text-center font-bold">${gpsInfo}${mapLink}</td>
        <td class="p-2.5 text-center">${badge}<div class="text-[10px] text-slate-500 mt-0.5">${l.status !== "valid" ? l.note : ""}</div></td>
        <td class="p-2.5 text-center space-x-1">
          <button onclick="viewLogPhoto('${l.id}')" class="px-2.5 py-1 bg-blue-600 text-white rounded font-bold">Ảnh</button>
          <button onclick="deleteLog('${l.id}')" class="px-2 py-1 bg-red-100 text-red-700 rounded font-bold">Xóa</button>
        </td>
      </tr>`
    )
    .join("");

  if (cardsEl) {
    cardsEl.innerHTML = enriched
      .map(
        ({ l, badge, gpsInfo, mapLink }) => `<div class="bg-white rounded-xl p-3.5 border border-slate-200 shadow-sm space-y-2 text-xs">
          <div class="flex items-start justify-between gap-2">
            <div>
              <div class="font-extrabold text-sm text-slate-900">${l.memberName}</div>
              <div class="text-[11px] text-slate-500">${l.memberAp || ""} • ${formatDateTimeVN(l.dateObj)}</div>
              ${
                l.substituteForName
                  ? `<div class="text-[11px] font-bold text-blue-700 mt-0.5">🔄 Trực thay: ${l.substituteForName}</div>`
                  : ""
              }
            </div>
            ${badge}
          </div>
          <div class="flex items-center justify-between text-[11px] bg-slate-50 rounded-lg p-2 border border-slate-100">
            <div>
              <div class="font-bold text-slate-800">📍 ${l.checkpointName}</div>
              <div class="text-slate-500">Ca ${l.shift} • GPS: <b>${gpsInfo}</b></div>
              ${mapLink}
            </div>
            <div class="flex gap-1.5 shrink-0">
              <button onclick="viewLogPhoto('${l.id}')" class="px-3 py-1.5 bg-blue-600 text-white rounded-lg font-bold">Ảnh</button>
              <button onclick="deleteLog('${l.id}')" class="px-2.5 py-1.5 bg-red-100 text-red-700 rounded-lg font-bold">Xóa</button>
            </div>
          </div>
          ${l.status !== "valid" ? `<div class="text-[11px] text-red-700 font-semibold">${l.note}</div>` : ""}
        </div>`
      )
      .join("");
  }
};

window.viewLogPhoto = function (id) {
  const l = state.logs.find(x => x.id === id);
  if (!l) return;
  document.getElementById("modal-photo-img").src = l.photo;
  const metaEl = document.getElementById("modal-photo-meta");
  const baseText = `${l.memberName} • ${l.checkpointName} • ${formatDateTimeVN(l.dateObj)} • ${l.note}`;
  if (l.userLat && l.userLng) {
    metaEl.innerHTML = `${baseText} <a href="https://www.google.com/maps?q=${l.userLat},${l.userLng}" target="_blank" rel="noopener" class="text-blue-700 underline ml-1">📍 Xem bản đồ (${l.userLat}, ${l.userLng})</a>`;
  } else {
    metaEl.textContent = baseText;
  }
  document.getElementById("modal-photo").classList.remove("hidden-el");
};

window.deleteLog = async function (id) {
  if (!confirm("Xóa bản ghi điểm danh này?")) return;
  if (useFirebase) {
    await deleteDoc(doc(db, "logs", id));
  } else {
    state.logs = state.logs.filter(l => l.id !== id);
    saveLocal();
    renderAdminLogs();
    renderDutyMatrix();
  }
};

// ======================================================================
// ADMIN: CHECKPOINTS (CREATE + EDIT + PRINT SINGLE / ALL QR)
// ======================================================================
function renderCheckpointsUI() {
  const userSel = document.getElementById("user-checkpoint-select");
  const filterSel = document.getElementById("filter-checkpoint");
  const curUserVal = state.lockedChotId || userSel.value;
  userSel.innerHTML = "";
  filterSel.innerHTML = '<option value="">Tất cả chốt</option>';
  state.checkpoints.forEach(cp => {
    userSel.innerHTML += `<option value="${cp.id}">${cp.name}</option>`;
    filterSel.innerHTML += `<option value="${cp.id}">${cp.name}</option>`;
  });
  if (curUserVal && state.checkpoints.some(c => c.id === curUserVal)) {
    userSel.value = curUserVal;
  }

  const listEl = document.getElementById("checkpoints-list");
  listEl.innerHTML = state.checkpoints
    .map(cp => {
      const baseUrl = window.location.origin + window.location.pathname;
      const qrUrl = `${baseUrl}?chot=${encodeURIComponent(cp.id)}`;
      return `<div class="bg-white rounded-xl p-4 border border-slate-200 shadow-sm flex flex-col justify-between gap-3">
        <div>
          <div class="font-extrabold text-slate-900 text-base">${cp.name}</div>
          <div class="text-xs text-slate-500 mt-0.5">${cp.address || ""}</div>
          <div class="text-[11px] font-mono text-slate-600 mt-2">GPS: ${cp.lat}, ${cp.lng} (Bán kính ${cp.radius}m)</div>
        </div>
        <div class="flex flex-wrap gap-1.5 pt-2 border-t border-slate-100">
          <button onclick="printQR('${cp.id}')" class="flex-1 py-2 bg-emerald-700 text-white rounded-lg text-xs font-bold">🖨️ In QR</button>
          <button onclick="editCheckpoint('${cp.id}')" class="px-3 py-2 bg-blue-50 text-blue-700 rounded-lg text-xs font-bold">Sửa</button>
          <button onclick="copyText('${qrUrl}')" class="px-3 py-2 bg-slate-100 text-slate-700 rounded-lg text-xs font-bold">Copy</button>
          <button onclick="deleteCheckpoint('${cp.id}')" class="px-3 py-2 bg-red-50 text-red-700 rounded-lg text-xs font-bold">Xóa</button>
        </div>
      </div>`;
    })
    .join("");
}

window.parseGoogleMapsCoord = function (text) {
  if (!text) return;
  const m = text.match(/(-?\d{1,2}\.\d{3,})\s*[,\s]\s*(-?\d{1,3}\.\d{3,})/);
  if (m) {
    document.getElementById("cp-lat").value = parseFloat(m[1]).toFixed(6);
    document.getElementById("cp-lng").value = parseFloat(m[2]).toFixed(6);
  }
};

window.fillCurrentGPSForCP = function () {
  getSmartPosition(
    pos => {
      document.getElementById("cp-lat").value = pos.coords.latitude.toFixed(6);
      document.getElementById("cp-lng").value = pos.coords.longitude.toFixed(6);
    },
    err => alert("Không lấy được GPS: " + getGPSErrorMessage(err))
  );
};

window.editCheckpoint = function (id) {
  const cp = state.checkpoints.find(c => c.id === id);
  if (!cp) return;
  document.getElementById("cp-edit-id").value = cp.id;
  document.getElementById("cp-name").value = cp.name;
  document.getElementById("cp-address").value = cp.address || "";
  document.getElementById("cp-lat").value = cp.lat;
  document.getElementById("cp-lng").value = cp.lng;
  document.getElementById("cp-radius").value = cp.radius;
  document.getElementById("cp-form-title").textContent = "Chỉnh sửa chốt trực";
  document.getElementById("cp-submit-btn").textContent = "💾 Lưu thay đổi chốt";
  document.getElementById("cp-cancel-edit").classList.remove("hidden-el");
};

window.cancelEditCheckpoint = function () {
  document.getElementById("cp-edit-id").value = "";
  document.getElementById("cp-name").value = "";
  document.getElementById("cp-address").value = "";
  document.getElementById("cp-lat").value = "";
  document.getElementById("cp-lng").value = "";
  document.getElementById("cp-radius").value = "50";
  document.getElementById("cp-form-title").textContent = "Tạo chốt trực mới";
  document.getElementById("cp-submit-btn").textContent = "+ Thêm chốt trực";
  document.getElementById("cp-cancel-edit").classList.add("hidden-el");
};

window.saveCheckpoint = async function () {
  const editId = document.getElementById("cp-edit-id").value;
  const name = document.getElementById("cp-name").value.trim();
  const address = document.getElementById("cp-address").value.trim();
  const lat = parseFloat(document.getElementById("cp-lat").value);
  const lng = parseFloat(document.getElementById("cp-lng").value);
  const radius = parseInt(document.getElementById("cp-radius").value, 10) || 50;
  if (!name || isNaN(lat) || isNaN(lng)) {
    return alert("Vui lòng nhập tên chốt và tọa độ GPS hợp lệ.");
  }

  const cp = { id: editId || "cp_" + Date.now(), name, address, lat, lng, radius };
  if (useFirebase) {
    await setDoc(doc(db, "checkpoints", cp.id), cp);
  } else {
    if (editId) {
      state.checkpoints = state.checkpoints.map(c => (c.id === editId ? cp : c));
    } else {
      state.checkpoints.push(cp);
    }
    saveLocal();
    renderCheckpointsUI();
    renderDutyMatrix();
  }
  cancelEditCheckpoint();
};

window.deleteCheckpoint = async function (id) {
  if (state.checkpoints.length <= 1) return alert("Cần giữ lại ít nhất 1 chốt trực.");
  if (!confirm("Xóa chốt trực này?")) return;
  if (useFirebase) {
    await deleteDoc(doc(db, "checkpoints", id));
  } else {
    state.checkpoints = state.checkpoints.filter(c => c.id !== id);
    saveLocal();
    renderCheckpointsUI();
    renderDutyMatrix();
  }
};

function buildQRCardHTML(cp, boxId) {
  return `<div class="qr-card-print border-4 border-[#0f2544] rounded-2xl p-5 text-center bg-white mx-auto w-[340px]">
    <img src="./logo-bca.png" alt="Logo Bộ Công an" class="w-16 h-14 mx-auto mb-1.5 object-contain" />
    <div class="text-xs font-bold text-amber-700 uppercase">CÔNG AN TP. ĐỒNG NAI</div>
    <div class="text-lg font-extrabold text-[#0f2544]">CÔNG AN XÃ PHÚ LÂM</div>
    <div class="text-[11px] font-bold text-slate-600 mt-0.5 pb-2 border-b border-slate-300">ĐIỂM DANH LỰC LƯỢNG ANTT CƠ SỞ</div>
    <div class="text-base font-extrabold text-emerald-800 mt-2.5">${cp.name}</div>
    <div class="text-xs text-slate-600 mb-2">${cp.address || ""}</div>
    <div id="${boxId}" class="flex justify-center my-2"></div>
    <div class="text-xs font-bold text-slate-800 mt-1.5">Quét mã QR để điểm danh trực</div>
  </div>`;
}

window.printQR = function (id) {
  const cp = state.checkpoints.find(c => c.id === id);
  if (!cp) return;
  const area = document.getElementById("print-area");
  area.innerHTML = `<div class="flex justify-center p-6">${buildQRCardHTML(cp, "print-qr-single")}</div>`;
  const url = `${window.location.origin}${window.location.pathname}?chot=${encodeURIComponent(cp.id)}`;
  new QRCode(document.getElementById("print-qr-single"), { text: url, width: 210, height: 210 });
  setTimeout(() => window.print(), 250);
};

window.printAllQRs = function () {
  const area = document.getElementById("print-area");
  area.innerHTML = `<div class="qr-print-grid">${state.checkpoints
    .map((cp, idx) => buildQRCardHTML(cp, `print-qr-${idx}`))
    .join("")}</div>`;
  state.checkpoints.forEach((cp, idx) => {
    const url = `${window.location.origin}${window.location.pathname}?chot=${encodeURIComponent(cp.id)}`;
    new QRCode(document.getElementById(`print-qr-${idx}`), { text: url, width: 180, height: 180 });
  });
  setTimeout(() => window.print(), 300);
};

window.copyText = function (txt) {
  navigator.clipboard.writeText(txt).then(() => alert("Đã sao chép đường dẫn chốt trực!"));
};

// ======================================================================
// ADMIN: MEMBERS (CREATE + EDIT + DELETE + RESTORE)
// ======================================================================
window.renderAdminMembers = function () {
  const ap = document.getElementById("admin-mem-ap-filter").value;
  const q = removeVietnameseTones(document.getElementById("admin-mem-search").value);
  const list = state.members.filter(
    m => (!ap || m.ap === ap) && (!q || removeVietnameseTones(m.name).includes(q))
  );
  const tbody = document.getElementById("admin-members-tbody");
  tbody.innerHTML = list
    .map(
      (m, i) => `<tr class="hover:bg-slate-50">
      <td class="p-2 text-center font-semibold">${i + 1}</td>
      <td class="p-2 font-bold text-slate-900">${m.name}</td>
      <td class="p-2 text-center">${m.dob}</td>
      <td class="p-2">${m.role}</td>
      <td class="p-2 font-semibold text-slate-700">${m.ap}</td>
      <td class="p-2 text-center space-x-1">
        <button onclick="editMemberAdmin('${m.id}')" class="px-2 py-1 bg-blue-50 text-blue-700 rounded font-bold hover:bg-blue-100">Sửa</button>
        <button onclick="deleteMemberAdmin('${m.id}')" class="px-2 py-1 bg-red-50 text-red-700 rounded font-bold hover:bg-red-100">Xóa</button>
      </td>
    </tr>`
    )
    .join("");
};

window.editMemberAdmin = function (id) {
  const m = state.members.find(x => x.id === id);
  if (!m) return;
  document.getElementById("mem-edit-id").value = m.id;
  document.getElementById("mem-name").value = m.name;
  document.getElementById("mem-dob").value = m.dob;
  document.getElementById("mem-role").value = m.role;
  document.getElementById("mem-ap").value = m.ap;
  document.getElementById("mem-submit-btn").textContent = "Lưu";
  document.getElementById("mem-cancel-edit").classList.remove("hidden-el");
};

window.cancelEditMember = function () {
  document.getElementById("mem-edit-id").value = "";
  document.getElementById("mem-name").value = "";
  document.getElementById("mem-dob").value = "";
  document.getElementById("mem-submit-btn").textContent = "+ Thêm đ/c";
  document.getElementById("mem-cancel-edit").classList.add("hidden-el");
};

window.saveMemberAdmin = async function () {
  const editId = document.getElementById("mem-edit-id").value;
  const name = document.getElementById("mem-name").value.trim();
  const dob = document.getElementById("mem-dob").value.trim() || "---";
  const role = document.getElementById("mem-role").value;
  const ap = document.getElementById("mem-ap").value;
  if (!name) return alert("Nhập họ và tên.");
  const m = { id: editId || "m_" + Date.now(), name, dob, role, ap };
  if (useFirebase) {
    await setDoc(doc(db, "members", m.id), m);
  } else {
    if (editId) {
      state.members = state.members.map(x => (x.id === editId ? m : x));
    } else {
      state.members.push(m);
    }
    saveLocal();
    document.getElementById("member-count-badge").textContent = state.members.length;
    renderAdminMembers();
    renderUserMemberOptions();
    renderRememberedCard();
  }
  cancelEditMember();
};

window.deleteMemberAdmin = async function (id) {
  if (!confirm("Xóa đồng chí này khỏi danh sách?")) return;
  if (useFirebase) {
    await deleteDoc(doc(db, "members", id));
  } else {
    state.members = state.members.filter(m => m.id !== id);
    saveLocal();
    document.getElementById("member-count-badge").textContent = state.members.length;
    renderAdminMembers();
    renderUserMemberOptions();
    renderRememberedCard();
  }
};

window.restoreDefaultMembers = async function () {
  if (!confirm("Khôi phục đủ 76 đồng chí theo Quyết định 2267/QĐ-UBND?")) return;
  if (useFirebase) {
    for (const m of DEFAULT_MEMBERS) {
      await setDoc(doc(db, "members", m.id), m);
    }
  } else {
    state.members = [...DEFAULT_MEMBERS];
    saveLocal();
    document.getElementById("member-count-badge").textContent = state.members.length;
    renderAdminMembers();
    renderUserMemberOptions();
    renderRememberedCard();
  }
  alert("Đã khôi phục đủ 76 đồng chí!");
};

// ======================================================================
// SETTINGS, BACKUP & FIREBASE UI CONFIG
// ======================================================================
window.updateAdminPin = async function () {
  const np = document.getElementById("new-pin-input").value.trim();
  if (np.length < 4) return alert("Mã PIN cần tối thiểu 4 ký tự.");
  state.adminPin = np;
  if (useFirebase) {
    await setDoc(doc(db, "settings", "security"), { adminPin: np });
  } else {
    saveLocal();
  }
  document.getElementById("new-pin-input").value = "";
  alert("Đã cập nhật mã PIN mới!");
};

window.exportBackupJSON = function () {
  const payload = {
    version: "v3",
    exportedAt: new Date().toISOString(),
    checkpoints: state.checkpoints,
    members: state.members,
    logs: state.logs.map(({ dateObj, ...rest }) => rest)
  };
  const blob = new Blob([JSON.stringify(payload, null, 2)], { type: "application/json" });
  const a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = `Backup_ANTT_PhuLam_${formatDateYMD(new Date())}.json`;
  a.click();
};

window.importBackupJSON = function (event) {
  const file = event.target.files?.[0];
  if (!file) return;
  const reader = new FileReader();
  reader.onload = async e => {
    try {
      const data = JSON.parse(e.target.result);
      if (!Array.isArray(data.checkpoints) || !Array.isArray(data.members)) {
        return alert("File sao lưu không đúng định dạng.");
      }
      if (!confirm("Nhập file sao lưu sẽ ghi đè danh sách chốt & nhân sự hiện tại. Tiếp tục?")) return;
      if (useFirebase) {
        for (const cp of data.checkpoints) await setDoc(doc(db, "checkpoints", cp.id), cp);
        for (const m of data.members) await setDoc(doc(db, "members", m.id), m);
      } else {
        state.checkpoints = data.checkpoints;
        state.members = data.members;
        if (Array.isArray(data.logs)) {
          state.logs = data.logs.map(l => ({ ...l, dateObj: new Date(l.clientIso || Date.now()) }));
        }
        saveLocal();
        renderCheckpointsUI();
        renderAdminMembers();
        renderUserMemberOptions();
        renderAdminLogs();
        renderDutyMatrix();
      }
      alert("Đã phục hồi dữ liệu thành công!");
    } catch (_) {
      alert("Không đọc được file JSON.");
    }
  };
  reader.readAsText(file);
  event.target.value = "";
};

window.saveFirebaseConfigUI = function () {
  const raw = document.getElementById("firebase-config-input").value.trim();
  try {
    // Cho phép dán cả dạng JS object hoặc JSON chuẩn
    const cleaned = raw.replace(/(\w+)\s*:/g, '"$1":').replace(/'/g, '"').replace(/,\s*}/g, "}");
    let parsed;
    try {
      parsed = JSON.parse(raw);
    } catch (_) {
      parsed = JSON.parse(cleaned);
    }
    if (!parsed.apiKey) return alert("Thiếu apiKey trong cấu hình Firebase.");
    localStorage.setItem("cax_firebase_config", JSON.stringify(parsed));
    alert("Đã lưu cấu hình Firebase! Trang sẽ tải lại để kết nối.");
    window.location.reload();
  } catch (_) {
    alert("Định dạng JSON không hợp lệ. Vui lòng kiểm tra lại.");
  }
};

window.clearFirebaseConfigUI = function () {
  localStorage.removeItem("cax_firebase_config");
  alert("Đã xóa cấu hình Firebase lưu cục bộ! Trang sẽ tải lại.");
  window.location.reload();
};

window.purgeOldLogs = async function () {
  const days = parseInt(document.getElementById("purge-days-select").value, 10) || 60;
  const cutoff = new Date();
  cutoff.setDate(cutoff.getDate() - days);
  const cutoffYMD = formatDateYMD(cutoff);

  if (
    !confirm(
      `Xóa toàn bộ nhật ký trước ngày ${cutoffYMD} (cũ hơn ${days} ngày)? Hãy chắc chắn bạn đã xuất Excel hoặc JSON sao lưu trước.`
    )
  ) {
    return;
  }

  let deleted = 0;
  if (useFirebase) {
    const q = query(collection(db, "logs"), where("dateYMD", "<", cutoffYMD));
    const snap = await getDocs(q);
    for (const d of snap.docs) {
      await deleteDoc(doc(db, "logs", d.id));
      deleted++;
    }
  } else {
    const before = state.logs.length;
    state.logs = state.logs.filter(l => (l.dateYMD || formatDateYMD(l.dateObj)) >= cutoffYMD);
    deleted = before - state.logs.length;
    saveLocal();
    renderAdminLogs();
    renderDutyMatrix();
  }
  alert(`Đã dọn sạch ${deleted} bản ghi cũ trước ngày ${cutoffYMD}!`);
};

// ======================================================================
// EXPORT EXCEL (3 SHEETS: TONG HOP KH509 + CHUYEN CAN + NHAT KY)
// ======================================================================
window.exportExcelReport = function () {
  const list = getFilteredLogs();
  const total = list.length;
  const valid = list.filter(l => l.status === "valid").length;
  const dup = list.filter(l => l.status === "duplicate").length;
  const out = list.filter(l => l.status === "out_of_range" || l.status === "warning").length;

  const summaryRows = [
    ["BÁO CÁO TỔNG HỢP ĐIỂM DANH QR LỰC LƯỢNG ANTT CƠ SỞ (PHỤC VỤ KH 509)"],
    ["Đơn vị: Công an xã Phú Lâm - TP. Đồng Nai"],
    [
      "Khoảng thời gian",
      `${document.getElementById("filter-from").value || "Từ đầu"} đến ${
        document.getElementById("filter-to").value || "Hiện tại"
      }`
    ],
    [],
    ["Chỉ tiêu", "Số lượng", "Tỷ lệ"],
    ["Tổng số lượt điểm danh", total, "100%"],
    ["Hợp lệ (đúng vị trí & thiết bị)", valid, total ? ((valid / total) * 100).toFixed(1) + "%" : "0%"],
    ["Cảnh báo trùng điện thoại", dup, total ? ((dup / total) * 100).toFixed(1) + "%" : "0%"],
    ["Lệch GPS / Bất thường", out, total ? ((out / total) * 100).toFixed(1) + "%" : "0%"]
  ];

  // Sheet 2: Chuyên cần theo từng đồng chí
  const attendanceRows = [
    ["STT", "Họ và tên", "Năm sinh", "Chức vụ", "Địa bàn Ấp", "Tổng lượt trực", "Hợp lệ", "Lệch GPS / Cảnh báo", "Trùng máy"]
  ];
  state.members.forEach((m, i) => {
    const mLogs = list.filter(l => l.memberId === m.id);
    const mValid = mLogs.filter(l => l.status === "valid").length;
    const mOut = mLogs.filter(l => l.status === "out_of_range" || l.status === "warning").length;
    const mDup = mLogs.filter(l => l.status === "duplicate").length;
    attendanceRows.push([i + 1, m.name, m.dob, m.role, m.ap, mLogs.length, mValid, mOut, mDup]);
  });

  // Sheet 3: Nhật ký chi tiết
  const detailRows = [
    ["STT", "Ngày giờ chuẩn", "Ca trực", "Họ và tên", "Địa bàn Ấp", "Chốt trực", "Khoảng cách (m)", "Sai số GPS (m)", "Tọa độ GPS", "Link Google Maps", "Trạng thái", "Ghi chú", "Mã thiết bị"]
  ];
  list.forEach((l, i) => {
    const statusText =
      l.status === "valid"
        ? "Hợp lệ"
        : l.status === "duplicate"
        ? "Trùng máy"
        : l.status === "warning"
        ? "Cảnh báo"
        : "Lệch vị trí";
    const coordsText = l.userLat && l.userLng ? `${l.userLat}, ${l.userLng}` : "";
    const mapUrl = l.userLat && l.userLng ? `https://www.google.com/maps?q=${l.userLat},${l.userLng}` : "";
    detailRows.push([
      i + 1,
      formatDateTimeVN(l.dateObj),
      l.shift,
      l.memberName,
      l.memberAp || "",
      l.checkpointName,
      l.distance >= 9999 ? "" : l.distance,
      l.accuracy && l.accuracy < 9999 ? l.accuracy : "",
      coordsText,
      mapUrl,
      statusText,
      l.note || "",
      l.deviceId || ""
    ]);
  });

  const wb = XLSX.utils.book_new();
  XLSX.utils.book_append_sheet(wb, XLSX.utils.aoa_to_sheet(summaryRows), "Tong_hop_KH509");
  XLSX.utils.book_append_sheet(wb, XLSX.utils.aoa_to_sheet(attendanceRows), "Chuyen_can_Nhan_su");
  XLSX.utils.book_append_sheet(wb, XLSX.utils.aoa_to_sheet(detailRows), "Nhat_ky_chi_tiet");
  XLSX.writeFile(wb, `Bao_cao_Diem_danh_ANTT_PhuLam_${formatDateYMD(new Date())}.xlsx`);
};

// ======================================================================
// BOOT
// ======================================================================
mountLogos();
populateSelects();
updateNetworkUI();
await initData();

const params = new URLSearchParams(window.location.search);
const chotParam = params.get("chot");
if (chotParam) {
  openUserApp(chotParam);
}
