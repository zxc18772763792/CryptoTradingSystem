window.ResearchTrackers = {
  render(data) {
    const body = document.getElementById("research-trackers-tbody");
    if (!body) return;
    body.replaceChildren();
    const entries = data?.trackers || [];
    for (const row of entries) {
      const tr = body.insertRow();
      for (const value of [row.name || row.id, row.status || ""]) tr.insertCell().textContent = value;
    }
    if (!entries.length) {
      const cell = body.insertRow().insertCell();
      cell.colSpan = 10;
      cell.textContent = "尚未注册策略";
    }
  },
  setError(message) {
    const body = document.getElementById("research-trackers-tbody");
    if (body) body.textContent = message;
  }
};
