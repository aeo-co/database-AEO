# Deploy services
- aeo-dashboard.service: systemd unit for the dashboard on :8000. Install:
  cp aeo-dashboard.service /etc/systemd/system/ && systemctl daemon-reload &&
  systemctl enable --now aeo-dashboard
- The MCP server (:8765) runs via aeo-mcp.service (already on the droplet).
- Research pipeline (weekly): research-collect.timer (Mon 11:00 UTC = 16:00 PKT, find newly
  cited Reddit/YouTube URLs and POST them to the n8n comment downloader) and
  research-process.timer (Mon 13:00 UTC = 18:00 PKT, analyze new comments and rebuild the
  client question lists). Needs N8N_RESEARCH_WEBHOOK in .env. Install:
  cp research-*.service research-*.timer /etc/systemd/system/ &&
  systemctl daemon-reload &&
  systemctl enable --now research-collect.timer research-process.timer
  Check: systemctl list-timers 'research-*'; logs: journalctl -u research-collect -u research-process
