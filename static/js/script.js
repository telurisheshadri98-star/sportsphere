// SportSphere Real-Time Telemetry, Booking & REST API Controls

function switchAuthTab(tab) {
  const loginForm = document.getElementById("panel-login");
  const regForm = document.getElementById("panel-register");
  const btnLogin = document.getElementById("tab-login-btn");
  const btnReg = document.getElementById("tab-register-btn");
  if (!loginForm || !regForm) return;

  if (tab === "register") {
    loginForm.style.display = "none";
    regForm.style.display = "block";
    btnLogin.classList.remove("active");
    btnReg.classList.add("active");
  } else {
    loginForm.style.display = "block";
    regForm.style.display = "none";
    btnLogin.classList.add("active");
    btnReg.classList.remove("active");
  }
}

function showUiToast(message, type = "success") {
  let stack = document.getElementById("dynamic-toast-stack");
  if (!stack) {
    stack = document.createElement("div");
    stack.id = "dynamic-toast-stack";
    stack.className = "flash-stack";
    const mainEl = document.querySelector("main.container");
    if (mainEl) mainEl.prepend(stack);
  }
  const el = document.createElement("div");
  el.className = `flash ${type}`;
  el.textContent = message;
  stack.prepend(el);
  setTimeout(() => el.remove(), 5000);
}

function updateBookingTotal() {
  const checkedTier = document.querySelector('input[name="tier_id"]:checked');
  const qtyInput = document.getElementById("qty-input");
  const totalEl = document.getElementById("booking-total");
  const summaryEl = document.getElementById("booking-summary-line");
  if (!checkedTier || !qtyInput || !totalEl) return;

  const price = Number(checkedTier.dataset.price || 0);
  const tierName = checkedTier.dataset.name || "Ticket";
  const maxSeats = Number(checkedTier.dataset.available || 10);
  let qty = Math.max(1, Math.min(10, Math.min(maxSeats, Number(qtyInput.value || 1))));
  qtyInput.value = qty;

  const total = price * qty;
  totalEl.textContent = "₹" + total.toLocaleString("en-IN");
  if (summaryEl) {
    summaryEl.textContent = `${qty} × ${tierName} (₹${price.toLocaleString("en-IN")} each)`;
  }
}

function stepQty(delta) {
  const qtyInput = document.getElementById("qty-input");
  if (!qtyInput) return;
  qtyInput.value = Number(qtyInput.value || 1) + delta;
  updateBookingTotal();
}

async function updateEventTelemetry(eventId, btnEl) {
  const statusEl = document.getElementById(`status-input-${eventId}`);
  const scoreEl = document.getElementById(`score-input-${eventId}`);
  if (!statusEl || !scoreEl) return;

  const origText = btnEl.textContent;
  btnEl.disabled = true;
  btnEl.textContent = "Saving...";

  try {
    const resp = await fetch(`/api/events/${encodeURIComponent(eventId)}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        status: statusEl.value,
        live_score: scoreEl.value.trim(),
      }),
    });
    const data = await resp.json();
    if (!resp.ok) {
      showUiToast(data.error || "Failed to update live telemetry.", "error");
    } else {
      showUiToast(`Updated '${data.event.title}' & published Amazon SNS alert.`, "success");
    }
  } catch (err) {
    showUiToast("Network error while updating telemetry.", "error");
  } finally {
    btnEl.disabled = false;
    btnEl.textContent = origText;
  }
}

async function deleteOrganizerEvent(eventId, title) {
  if (!confirm(`Delete event "${title}" from SportSphere?`)) return;
  try {
    const resp = await fetch(`/api/events/${encodeURIComponent(eventId)}`, {
      method: "DELETE",
    });
    const data = await resp.json();
    if (!resp.ok) {
      showUiToast(data.error || "Failed to delete event.", "error");
      return;
    }
    const row = document.getElementById(`org-row-${eventId}`);
    if (row) row.remove();
    showUiToast(`Event "${title}" deleted.`, "info");
  } catch (err) {
    showUiToast("Network error while deleting event.", "error");
  }
}

async function pollLivePulse() {
  const pulseIndicator = document.getElementById("live-pulse-indicator");
  if (!pulseIndicator) return;

  try {
    const resp = await fetch("/api/live-pulse", { cache: "no-store" });
    if (!resp.ok) return;
    const data = await resp.json();

    if (Array.isArray(data.events)) {
      data.events.forEach((evt) => {
        const scoreEl = document.getElementById(`score-${evt.event_id}`);
        const seatsEl = document.getElementById(`seats-${evt.event_id}`);
        const fillEl = document.getElementById(`fill-${evt.event_id}`);
        if (scoreEl && evt.live_score) scoreEl.textContent = evt.live_score;
        if (seatsEl) seatsEl.textContent = `${evt.available_seats} / ${evt.total_seats} seats left`;
        if (fillEl) fillEl.style.width = `${evt.fill_pct}%`;
      });
    }

    const snsFeed = document.getElementById("live-sns-feed");
    if (snsFeed && Array.isArray(data.sns_logs)) {
      snsFeed.innerHTML = data.sns_logs
        .slice(0, 5)
        .map(
          (log) => `
          <div style="padding:10px;border-radius:10px;background:#091020;border:1px solid rgba(148,163,184,0.14);margin-bottom:8px;">
            <div style="display:flex;justify-content:space-between;gap:8px;font-size:0.75rem;margin-bottom:4px;">
              <strong style="color:#22d3ee;">${escapeHtml(log.subject)}</strong>
              <span class="mono" style="color:#a3e635;">${escapeHtml(log.delivery_status)}</span>
            </div>
            <div style="font-size:0.82rem;color:#cbd5e1;">${escapeHtml(log.message)}</div>
            <div class="mono" style="font-size:0.68rem;color:#64748b;margin-top:4px;">${escapeHtml(log.timestamp)} • ${escapeHtml(log.recipient)}</div>
          </div>`
        )
        .join("");
    }
  } catch (_) {
    // Silent retry on next interval
  }
}

function escapeHtml(str) {
  return String(str || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

document.addEventListener("DOMContentLoaded", () => {
  updateBookingTotal();
  if (document.getElementById("live-pulse-indicator")) {
    setInterval(pollLivePulse, 8000);
  }
});
