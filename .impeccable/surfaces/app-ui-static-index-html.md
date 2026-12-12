---
version: 1
slug: "app-ui-static-index-html"
primary_target: "app/ui/static/index.html"
related_targets: []
---

# Alert Engine trader UI (app/ui/static/index.html)

Mode: Operate. Audience: hackathon judges at a live demo and working traders, weighted equally. Task: build a rule in seconds, watch it fire, trust each alert. Constraints: every current feature kept (see PRODUCT.md); static file, no build step; light paper world (projector + desk daylight).

## Direction contract

FORM: Contract Note (broker trade confirmations and order tickets). seed:e183e5f763736912
THESIS: Every alert is a numbered confirmation, stamped once and never reissued. Refuses the generic rounded-card SaaS dashboard and the neon terminal.
OWN-WORLD: Pale security-tint green form stock ground, white ticket stock panels, navy-black ink header bar, carbon-violet for every recorded figure (serials, trigger values), rubber-stamp red only for FIRED/VOID marks and errors. Ruled 1px hairline fields, square corners, small tracked caps field labels, tabular figures.
STORY: Left: the order ticket (rule builder) and the armed-rules register. Right: the confirmations ledger, newest at top, each alert with a serial number, rule, symbol, values, triggered and detected times.
FIRST VIEWPORT: Navy header with trader and live status; ticket with templates, symbols, condition rows and Arm rule; ledger with fixed columns.
SIGNATURE: A new alert lands with a FIRED rubber stamp that thumps once (scale + blur settle); deleted rules remain struck through with VOID until reload. Ledger columns never move.
RAISES: VOID cancellation (ticket wallet); fixed-column tabular ledger (split-flap); strict hairline modules and compact type (high-density).
