window.ResearchTrackers = {
  render(data) {
    const body = document.getElementById("research-trackers-tbody");
    if (!body) return;
    body.replaceChildren();
    const entries = data?.trackers || [];
    for (const row of entries) {
      const tr = body.insertRow();
      const mean = Number.isFinite(row.mean_net) ? (100 * row.mean_net).toFixed(3) + "%" : "—";
      const date = (row.date || "—") + (row.late ? " · 补录" : "");
      for (const value of [row.name || row.id, row.status || "", row.samples ?? "—", mean, date]) {
        tr.insertCell().textContent = value;
      }
    }
    if (!entries.length) {
      const cell = body.insertRow().insertCell();
      cell.colSpan = 5;
      cell.textContent = "尚未注册策略";
    }
  },
  setError(message) {
    const body = document.getElementById("research-trackers-tbody");
    if (body) body.textContent = message;
  }
};
