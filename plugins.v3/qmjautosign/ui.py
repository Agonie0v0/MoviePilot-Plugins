"""MoviePilot V3 theme-aware UI builders for QmjAutoSign."""
from __future__ import annotations

from datetime import datetime
import re
from typing import Any, Dict, List, Optional, Tuple


MAX_VISIBLE_HISTORY = 50
_EMPTY_VALUES = {"", "—", "-", "None", "none", "null", "0"}

# Scoped CSS using Vuetify 3 theme tokens so light/dark/glass themes stay crisp.
STYLES = """
@keyframes qmj-reveal{from{opacity:0;transform:translateY(-4px)}to{opacity:1;transform:translateY(0)}}
.qmj-ui{
  --qmj-ease:cubic-bezier(.22,1,.36,1);
  --qmj-surface:rgb(var(--v-theme-surface));
  --qmj-subtle-bg:color-mix(in srgb,rgb(var(--v-theme-on-surface)) 2.6%,rgb(var(--v-theme-surface)));
  --qmj-well:color-mix(in srgb,rgb(var(--v-theme-on-surface)) 4.8%,rgb(var(--v-theme-surface)));
  --qmj-line:rgba(var(--v-theme-on-surface),.075);
  --qmj-line-strong:rgba(var(--v-theme-on-surface),.11);
  --qmj-line-hover:rgba(var(--v-theme-on-surface),.20);
  --qmj-muted:color-mix(in srgb,rgb(var(--v-theme-on-surface)) 58%,rgb(var(--v-theme-surface)));
  --qmj-faint:color-mix(in srgb,rgb(var(--v-theme-on-surface)) 40%,rgb(var(--v-theme-surface)));
  --qmj-shadow-sm:0 1px 2px rgba(0,0,0,.035);
  color:rgb(var(--v-theme-on-surface));font-size:14px;line-height:1.5;max-width:100%;container-type:inline-size
}
.qmj-ui *{box-sizing:border-box}
.qmj-ui h2,.qmj-ui h3,.qmj-ui p{margin:0}
.qmj-ui h2{font-size:18px;line-height:1.35;font-weight:680;letter-spacing:-.02em}
.qmj-ui h3{font-size:14.5px;line-height:1.4;font-weight:650;letter-spacing:-.01em}
.qmj-ui .qmj-muted{color:var(--qmj-muted);opacity:1}
.qmj-ui .qmj-copy{overflow-wrap:anywhere}
.qmj-ui .qmj-header{
  display:flex;align-items:center;justify-content:space-between;gap:12px;
  margin-bottom:16px;padding:2px 0 14px;border-bottom:1px solid var(--qmj-line)
}
.qmj-ui .qmj-header-main{flex:1;min-width:0}
.qmj-ui .qmj-heading{display:flex;align-items:center;flex-wrap:wrap;gap:10px}
.qmj-ui .qmj-subline{
  font-size:12.5px;color:var(--qmj-muted);margin-top:4px;
  font-variant-numeric:tabular-nums;overflow-wrap:anywhere
}
.qmj-ui .qmj-refresh-btn{
  border-radius:8px!important;background:var(--qmj-surface)!important;
  border-color:var(--qmj-line-strong)!important;box-shadow:var(--qmj-shadow-sm);
  min-height:34px!important;letter-spacing:0;flex-shrink:0;
  transition:transform 140ms var(--qmj-ease),border-color 150ms ease
}
.qmj-ui .qmj-refresh-btn:active{transform:scale(.97)}
.qmj-ui .qmj-badge{
  display:inline-flex;align-items:center;gap:6px;height:22px;padding:0 8px;border-radius:6px;
  font-size:12px;font-weight:600;line-height:1;background:var(--qmj-subtle-bg);
  border:1px solid var(--qmj-line-strong);flex-shrink:0;
  color:color-mix(in srgb,rgb(var(--v-theme-on-surface)) 84%,rgb(var(--v-theme-surface)));
  white-space:nowrap
}
.qmj-ui .qmj-dot{width:6px;height:6px;border-radius:999px;flex-shrink:0;background:var(--qmj-faint)}
.qmj-ui .qmj-badge[data-tone=success]{
  background:rgba(var(--v-theme-success),.07);border-color:rgba(var(--v-theme-success),.22)
}
.qmj-ui .qmj-badge[data-tone=success] .qmj-dot{
  background:color-mix(in srgb,rgb(var(--v-theme-success)) 82%,rgb(var(--v-theme-on-surface)))
}
.qmj-ui .qmj-badge[data-tone=info]{
  background:rgba(var(--v-theme-info),.07);border-color:rgba(var(--v-theme-info),.22)
}
.qmj-ui .qmj-badge[data-tone=info] .qmj-dot{
  background:color-mix(in srgb,rgb(var(--v-theme-info)) 82%,rgb(var(--v-theme-on-surface)))
}
.qmj-ui .qmj-badge[data-tone=warning]{
  background:rgba(var(--v-theme-warning),.08);border-color:rgba(var(--v-theme-warning),.26)
}
.qmj-ui .qmj-badge[data-tone=warning] .qmj-dot{background:rgb(var(--v-theme-warning))}
.qmj-ui .qmj-badge[data-tone=error]{
  background:rgba(var(--v-theme-error),.065);border-color:rgba(var(--v-theme-error),.24);
  color:color-mix(in srgb,rgb(var(--v-theme-error)) 76%,rgb(var(--v-theme-on-surface)))
}
.qmj-ui .qmj-badge[data-tone=error] .qmj-dot{background:rgb(var(--v-theme-error))}

/* Overview metrics */
.qmj-ui .qmj-metrics{
  display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:10px;margin-bottom:16px
}
.qmj-ui .qmj-metric{
  padding:13px 14px 11px;border:1px solid var(--qmj-line-strong);border-radius:12px;
  min-width:0;background:var(--qmj-surface);box-shadow:var(--qmj-shadow-sm);
  transition:border-color 150ms ease
}
.qmj-ui .qmj-metric-label{
  display:flex;align-items:center;justify-content:space-between;gap:6px;
  color:var(--qmj-muted);font-size:12px;font-weight:580
}
.qmj-ui .qmj-metric-label .v-icon{color:var(--qmj-faint);flex-shrink:0}
.qmj-ui .qmj-metric-value{
  font-size:24px;line-height:1.2;font-weight:700;letter-spacing:-.025em;
  font-variant-numeric:tabular-nums;margin:6px 0 0;color:rgb(var(--v-theme-on-surface));
  overflow:hidden;text-overflow:ellipsis;white-space:nowrap
}
.qmj-ui .qmj-metric-zero{color:var(--qmj-muted);font-weight:620}
.qmj-ui .qmj-metric-caption{
  font-size:11.5px;color:var(--qmj-muted);margin-top:6px;padding-top:6px;
  border-top:1px solid var(--qmj-line);font-variant-numeric:tabular-nums;
  white-space:nowrap;overflow:hidden;text-overflow:ellipsis
}
.qmj-ui .qmj-overview-empty{
  display:flex;align-items:center;gap:10px;padding:12px 14px;margin-bottom:16px;
  border-radius:11px;border:1px dashed var(--qmj-line-strong);
  background:var(--qmj-subtle-bg);font-size:13px;color:var(--qmj-muted)
}
.qmj-ui .qmj-overview-empty .v-icon{color:var(--qmj-faint);flex-shrink:0}

/* History toolbar & filters */
.qmj-ui .qmj-section-bar{
  display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;
  gap:10px;margin-bottom:12px
}
.qmj-ui .qmj-filters{
  display:flex;flex-wrap:wrap;gap:4px;border:1px solid var(--qmj-line-strong);
  background:var(--qmj-well);padding:3px;border-radius:10px
}
.qmj-ui .qmj-filter{
  position:relative;cursor:pointer;display:flex;align-items:center;justify-content:center;gap:6px;
  padding:5px 11px;border-radius:7px;font-size:12.5px;min-height:30px;color:var(--qmj-muted);
  user-select:none;transition:background 150ms ease,color 150ms ease,transform 120ms var(--qmj-ease)
}
.qmj-ui .qmj-filter:active{transform:scale(.97)}
.qmj-ui .qmj-filter input{position:absolute;opacity:0;width:1px;height:1px}
.qmj-ui .qmj-filter:has(input:checked){
  color:rgb(var(--v-theme-on-surface));background:var(--qmj-surface);
  box-shadow:0 1px 3px rgba(0,0,0,.08),0 0 0 1px var(--qmj-line-strong);font-weight:640
}
.qmj-ui .qmj-filter:has(input:focus-visible){outline:2px solid rgb(var(--v-theme-primary));outline-offset:2px}
.qmj-ui .qmj-count{
  display:inline-flex;align-items:center;justify-content:center;min-width:18px;height:18px;
  padding:0 5px;border-radius:999px;background:rgba(var(--v-theme-on-surface),.06);
  font-size:11px;font-weight:600;color:var(--qmj-muted);font-variant-numeric:tabular-nums
}
.qmj-ui .qmj-filter:has(input:checked) .qmj-count{
  background:var(--qmj-well);color:rgb(var(--v-theme-on-surface))
}
.qmj-ui .qmj-toolbar-meta{display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.qmj-ui .qmj-density-toggle>summary{
  display:inline-flex;align-items:center;gap:5px;padding:4px 10px;min-height:30px;border-radius:8px;
  border:1px solid var(--qmj-line-strong);background:var(--qmj-surface);color:var(--qmj-muted);
  font-size:12px;font-weight:580;cursor:pointer;list-style:none;user-select:none;
  transition:background 150ms ease,border-color 150ms ease,transform 120ms var(--qmj-ease)
}
.qmj-ui .qmj-density-toggle>summary:active{transform:scale(.97)}
.qmj-ui .qmj-density-toggle[open]>summary{
  color:rgb(var(--v-theme-on-surface));background:var(--qmj-well);border-color:var(--qmj-line-hover)
}
.qmj-ui summary::-webkit-details-marker{display:none}

/* History rows */
.qmj-ui .qmj-list{display:grid;gap:7px;margin-bottom:14px}
.qmj-ui .qmj-item{
  position:relative;border:1px solid var(--qmj-line-strong);border-radius:11px;
  padding:10px 14px;min-width:0;background:var(--qmj-surface);
  box-shadow:var(--qmj-shadow-sm);transition:border-color 150ms ease
}
.qmj-ui .qmj-item[data-category=failed]{border-color:rgba(var(--v-theme-error),.24)}
.qmj-ui .qmj-row{
  display:flex;align-items:center;gap:10px;min-width:0
}
.qmj-ui .qmj-item:has(.qmj-item-details) .qmj-row{padding-right:34px}
.qmj-ui .qmj-time{
  font-size:12.5px;color:var(--qmj-muted);font-variant-numeric:tabular-nums;
  white-space:nowrap;flex-shrink:0
}
.qmj-ui .qmj-rewards{display:inline-flex;align-items:center;gap:5px;flex-shrink:0}
.qmj-ui .qmj-pill{
  display:inline-flex;align-items:center;height:20px;padding:0 7px;border-radius:5px;
  font-size:11.5px;font-weight:600;line-height:1;white-space:nowrap;
  font-variant-numeric:tabular-nums;background:var(--qmj-well);
  border:1px solid var(--qmj-line);color:rgb(var(--v-theme-on-surface))
}
.qmj-ui .qmj-summary{
  flex:1;min-width:0;font-size:13px;color:var(--qmj-muted);
  overflow:hidden;text-overflow:ellipsis;white-space:nowrap
}
.qmj-ui .qmj-item[data-category=failed] .qmj-summary{
  color:color-mix(in srgb,rgb(var(--v-theme-error)) 62%,rgb(var(--v-theme-on-surface)))
}
.qmj-ui .qmj-item:has(.qmj-item-details[open]) .qmj-summary{opacity:.45}
.qmj-ui .qmj-item-details>summary{
  position:absolute;right:10px;top:8px;display:flex;align-items:center;justify-content:center;
  width:28px;height:28px;border-radius:7px;background:transparent;
  border:1px solid transparent;color:var(--qmj-muted);cursor:pointer;list-style:none;
  transition:background 150ms ease,border-color 150ms ease,color 150ms ease,transform 120ms var(--qmj-ease)
}
.qmj-ui .qmj-item-details>summary:active{transform:scale(.95)}
.qmj-ui .qmj-item-details[open]>summary{
  background:var(--qmj-well);border-color:var(--qmj-line-strong);color:rgb(var(--v-theme-on-surface))
}
.qmj-ui .qmj-item-details>summary span{
  position:absolute;width:1px;height:1px;clip-path:inset(50%);overflow:hidden;white-space:nowrap
}
.qmj-ui .qmj-item-details>summary .v-icon{transition:transform 180ms var(--qmj-ease)}
.qmj-ui .qmj-item-details[open]>summary .v-icon{transform:rotate(180deg)}
.qmj-ui .qmj-item-body{
  border-top:1px solid var(--qmj-line);padding-top:10px;margin-top:10px;
  animation:qmj-reveal 160ms var(--qmj-ease)
}
.qmj-ui .qmj-detail-box{
  padding:9px 12px;border-radius:9px;background:var(--qmj-subtle-bg);
  border:1px solid var(--qmj-line);min-width:0
}
.qmj-ui .qmj-detail-label{font-size:11.5px;font-weight:640;color:var(--qmj-muted);margin-bottom:4px}
.qmj-ui .qmj-detail-code{
  display:block;margin:0;font-family:ui-monospace,"Cascadia Code",Consolas,monospace;
  font-size:12px;line-height:1.6;color:rgb(var(--v-theme-on-surface));
  white-space:pre-wrap;overflow-wrap:anywhere;user-select:all
}
.qmj-ui:has(.qmj-density-toggle[open]) .qmj-list{gap:4px}
.qmj-ui:has(.qmj-density-toggle[open]) .qmj-item{padding:7px 12px}
.qmj-ui:has(.qmj-density-toggle[open]) .qmj-item-details>summary{top:5px}

/* Filter rules */
.qmj-ui .qmj-filter-empty{display:none}
.qmj-ui:has(input[value=success]:checked) .qmj-item:not([data-category=success]),
.qmj-ui:has(input[value=failed]:checked) .qmj-item:not([data-category=failed]),
.qmj-ui:has(input[value=skipped]:checked) .qmj-item:not([data-category=skipped]){display:none}
.qmj-ui:has(input[value=success]:checked) .qmj-filter-empty[data-filter=success],
.qmj-ui:has(input[value=failed]:checked) .qmj-filter-empty[data-filter=failed],
.qmj-ui:has(input[value=skipped]:checked) .qmj-filter-empty[data-filter=skipped]{display:block}

/* Empty & footer */
.qmj-ui .qmj-empty{
  text-align:center;padding:34px 18px;border:1px dashed var(--qmj-line-strong);
  border-radius:12px;background:var(--qmj-surface);margin-bottom:14px
}
.qmj-ui .qmj-empty .v-icon{color:var(--qmj-faint)}
.qmj-ui .qmj-empty h3{margin:10px 0 5px}
.qmj-ui .qmj-footer{
  font-size:12px;color:var(--qmj-muted);margin-top:12px;padding:10px 14px;
  border-radius:10px;background:var(--qmj-subtle-bg);border:1px solid var(--qmj-line);
  overflow-wrap:anywhere
}

/* Settings form */
.qmj-ui .qmj-switches{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px;margin-bottom:14px}
.qmj-ui .qmj-switches-2{grid-template-columns:repeat(2,minmax(0,1fr));margin-bottom:0}
.qmj-ui .qmj-toggle{
  display:flex;align-items:center;justify-content:space-between;gap:12px;min-width:0;
  padding:13px 15px;border:1px solid var(--qmj-line-strong);border-radius:12px;
  background:var(--qmj-surface);box-shadow:var(--qmj-shadow-sm);
  transition:border-color 150ms ease
}
.qmj-ui .qmj-toggle:has(input:checked){border-color:var(--qmj-line-hover)}
.qmj-ui .qmj-toggle-warn:has(input:checked){border-color:rgba(var(--v-theme-warning),.45)}
.qmj-ui .qmj-toggle-danger{border-color:rgba(var(--v-theme-error),.20)}
.qmj-ui .qmj-toggle-danger:has(input:checked){border-color:rgba(var(--v-theme-error),.48)}
.qmj-ui .qmj-toggle-copy{min-width:0;flex:1}
.qmj-ui .qmj-toggle label{display:block;font-size:13.5px;font-weight:640;cursor:pointer}
.qmj-ui .qmj-toggle .v-switch{flex:0 0 auto}
.qmj-ui .qmj-section{
  padding:16px 18px;margin-bottom:12px;border:1px solid var(--qmj-line-strong);
  border-radius:12px;background:var(--qmj-surface);box-shadow:var(--qmj-shadow-sm)
}
.qmj-ui .qmj-section-head{display:flex;align-items:center;gap:8px;margin-bottom:4px}
.qmj-ui .qmj-section-desc{font-size:12.5px;color:var(--qmj-muted);margin-bottom:14px}
.qmj-ui .qmj-fields{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px 16px}
.qmj-ui .qmj-fields-4{grid-template-columns:repeat(4,minmax(0,1fr))}
.qmj-ui .qmj-field{min-width:0}
.qmj-ui .qmj-field-full{grid-column:1/-1}
.qmj-ui .qmj-field-label{display:block;font-weight:620;font-size:13px;margin-bottom:5px}
.qmj-ui .qmj-hint{font-size:12px;color:var(--qmj-muted);margin-top:4px;line-height:1.5;overflow-wrap:anywhere}
.qmj-ui .v-field{border-radius:9px!important;background:var(--qmj-surface)}
.qmj-ui .qmj-disclosure{
  border:1px solid var(--qmj-line-strong);border-radius:12px;background:var(--qmj-surface);
  margin-bottom:12px;box-shadow:var(--qmj-shadow-sm);overflow:hidden;
  transition:border-color 150ms ease
}
.qmj-ui .qmj-disclosure[open]{border-color:var(--qmj-line-hover)}
.qmj-ui .qmj-disclosure>summary{
  display:flex;align-items:center;gap:9px;min-height:46px;padding:10px 15px;
  cursor:pointer;list-style:none;font-weight:640;font-size:13.5px;user-select:none;
  transition:background 150ms ease
}
.qmj-ui .qmj-disclosure>summary .v-icon{color:var(--qmj-muted);flex-shrink:0}
.qmj-ui .qmj-disclosure[open]>summary{
  border-bottom:1px solid var(--qmj-line);background:var(--qmj-subtle-bg)
}
.qmj-ui .qmj-disclosure>summary::after{
  content:'›';display:inline-flex;align-items:center;justify-content:center;width:22px;height:22px;
  border-radius:6px;background:var(--qmj-well);color:var(--qmj-muted);font-size:17px;line-height:1;
  flex-shrink:0;margin-left:auto;transition:transform 180ms var(--qmj-ease)
}
.qmj-ui .qmj-disclosure[open]>summary::after{transform:rotate(90deg);color:rgb(var(--v-theme-on-surface))}
.qmj-ui .qmj-disclosure-body{padding:14px 16px 16px;animation:qmj-reveal 160ms var(--qmj-ease)}
.qmj-ui .qmj-help-list{
  display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px;margin:0;padding:0;list-style:none
}
.qmj-ui .qmj-help-card{
  padding:11px 13px;border-radius:10px;background:var(--qmj-subtle-bg);border:1px solid var(--qmj-line)
}
.qmj-ui .qmj-help-card h3{display:flex;align-items:center;gap:7px;font-size:13px}
.qmj-ui .qmj-help-card h3::before{
  content:'';width:5px;height:5px;border-radius:999px;background:var(--qmj-faint);flex-shrink:0
}
.qmj-ui summary:focus-visible,.qmj-ui button:focus-visible,.qmj-ui input:focus-visible{
  outline:2px solid rgb(var(--v-theme-primary));outline-offset:2px;border-radius:6px
}
@media(hover:hover) and (pointer:fine){
  .qmj-ui .qmj-filter:hover,.qmj-ui .qmj-density-toggle>summary:hover,
  .qmj-ui .qmj-disclosure>summary:hover{background:var(--qmj-well)}
  .qmj-ui .qmj-metric:hover,.qmj-ui .qmj-item:hover,.qmj-ui .qmj-toggle:hover,
  .qmj-ui .qmj-refresh-btn:hover{border-color:var(--qmj-line-hover)}
  .qmj-ui .qmj-item-details>summary:hover{background:var(--qmj-well);color:rgb(var(--v-theme-on-surface))}
}
@container (max-width:720px){
  .qmj-ui .qmj-metrics{grid-template-columns:repeat(3,minmax(0,1fr))}
  .qmj-ui .qmj-switches{grid-template-columns:1fr}
  .qmj-ui .qmj-fields-4{grid-template-columns:repeat(2,minmax(0,1fr))}
  .qmj-ui .qmj-help-list{grid-template-columns:1fr}
  .qmj-ui .qmj-row{flex-wrap:wrap;gap:6px 10px}
  .qmj-ui .qmj-summary{flex-basis:100%}
}
@container (max-width:480px){
  .qmj-ui .qmj-metrics{grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}
  .qmj-ui .qmj-metric{padding:11px 12px}
  .qmj-ui .qmj-metric-value{font-size:21px}
  .qmj-ui .qmj-fields,.qmj-ui .qmj-fields-4{grid-template-columns:1fr}
  .qmj-ui .qmj-section{padding:14px}
  .qmj-ui .qmj-filter,.qmj-ui .qmj-density-toggle>summary{min-height:36px}
}
@media(prefers-reduced-motion:reduce){
  .qmj-ui *,.qmj-ui *::before,.qmj-ui *::after{animation:none!important;transition:none!important}
}
"""


def _node(component: str, text: Optional[str] = None, content: Optional[List[dict]] = None, **props: Any) -> dict:
    item: Dict[str, Any] = {"component": component}
    if props:
        item["props"] = props
    if text is not None:
        item["text"] = text
    if content is not None:
        item["content"] = content
    return item


def _box(content: List[dict], cls: str = "", **props: Any) -> dict:
    merged = {"class": cls, **props} if cls else props
    return _node("div", content=content, **merged)


def _icon(name: str, size: int = 16, **props: Any) -> dict:
    return _node("VIcon", name, **{"size": size, "aria-hidden": "true", **props})


def _badge(label: str, tone: str = "secondary") -> dict:
    return _node(
        "span",
        content=[
            _node("span", "", **{"class": "qmj-dot", "aria-hidden": "true"}),
            _node("span", label),
        ],
        **{"class": "qmj-badge", "data-tone": tone},
    )


def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    return " ".join(str(value).split()).strip()


def _is_meaningful_value(value: Any) -> bool:
    if value is None:
        return False
    return str(value).strip() not in _EMPTY_VALUES


def parse_history_record(record: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize both legacy V2 records and new V3 records into compact UI fields.

    Legacy failed records embedded full urllib3 tracebacks inside ``status``.
    Splitting them here keeps badges short and prevents table/row overflow
    without requiring users to wipe existing history.
    """
    date_str = _clean_text(record.get("date"))
    raw_status = _clean_text(record.get("status")) or "未知"
    raw_message = _clean_text(record.get("message"))
    if raw_message in ("—", "-"):
        raw_message = ""

    status_reason = ""
    if "跳过" in raw_status:
        category, tone = "skipped", "info"
        badge_label = "已跳过"
        if ":" in raw_status or "：" in raw_status:
            status_reason = re.split(r"[:：]", raw_status, maxsplit=1)[1].strip()
    elif any(key in raw_status for key in ("签到成功", "已签到")):
        category, tone = "success", "success"
        badge_label = "已签到" if "已签到" in raw_status and "签到成功" not in raw_status else "签到成功"
    else:
        category, tone = "failed", "error"
        if any(key in raw_status for key in ("超时", "网络", "Connection", "HTTPSConnectionPool", "Max retries")):
            badge_label = "网络超时"
        elif "锁定" in raw_status:
            badge_label = "账号锁定"
        elif "登录" in raw_status:
            badge_label = "登录失败"
        elif "未配置" in raw_status:
            badge_label = "缺少配置"
        elif "formhash" in raw_status.lower():
            badge_label = "页面异常"
        else:
            badge_label = "签到失败"

        if ":" in raw_status or "：" in raw_status:
            status_reason = re.split(r"[:：]", raw_status, maxsplit=1)[1].strip()
        elif raw_status != badge_label:
            status_reason = raw_status

    # Merge reason and message without repeating identical text.
    detail_parts: List[str] = []
    for part in (raw_message, status_reason):
        if part and not any(part in existing for existing in detail_parts):
            detail_parts.append(part)
    detail_text = " · ".join(detail_parts)

    if category == "success":
        summary_text = detail_text or "日常打卡"
    elif category == "skipped":
        summary_text = detail_text or "今日已完成签到"
    else:
        summary_text = detail_text or raw_status

    rewards: List[str] = []
    coins_gain = record.get("coins_gain")
    if _is_meaningful_value(coins_gain):
        rewards.append(f"铜币 +{str(coins_gain).strip()}")
    prestige_gain = record.get("prestige_gain")
    if _is_meaningful_value(prestige_gain):
        rewards.append(f"威望 +{str(prestige_gain).strip()}")

    has_long_detail = (
        category == "failed" and bool(detail_text)
    ) or len(summary_text) > 36

    return {
        "date": date_str or "—",
        "category": category,
        "tone": tone,
        "badge_label": badge_label,
        "summary": summary_text,
        "detail": detail_text or raw_status,
        "raw_status": raw_status,
        "rewards": rewards,
        "has_detail": has_long_detail,
    }


def _metric_card(label: str, value: Any, icon_name: str, caption: str = "") -> dict:
    has_value = value not in (None, "", "None", "—")
    val_str = str(value).strip() if has_value else "—"
    value_cls = "qmj-metric-value" + (" qmj-metric-zero" if (not has_value or val_str == "0") else "")
    children = [
        _box([_node("span", label), _icon(icon_name, size=15)], "qmj-metric-label"),
        _node("div", val_str, **{"class": value_cls, "title": f"{label}：{val_str}"}),
    ]
    if caption:
        children.append(_node("div", caption, **{"class": "qmj-metric-caption"}))
    return _box(children, "qmj-metric")


def _history_row(parsed: Dict[str, Any]) -> dict:
    row_children: List[dict] = [
        _badge(parsed["badge_label"], parsed["tone"]),
        _node("span", parsed["date"], **{"class": "qmj-time"}),
    ]
    if parsed["rewards"]:
        row_children.append(
            _box([_node("span", item, **{"class": "qmj-pill"}) for item in parsed["rewards"]], "qmj-rewards")
        )
    row_children.append(
        _node("span", parsed["summary"], **{"class": "qmj-summary", "title": parsed["detail"]})
    )

    item_children: List[dict] = [_box(row_children, "qmj-row")]
    if parsed["has_detail"]:
        detail_label = "错误详情（单击全选）" if parsed["category"] == "failed" else "完整反馈"
        item_children.append(
            _node(
                "details",
                content=[
                    _node(
                        "summary",
                        content=[_icon("mdi-chevron-down", size=16), _node("span", "展开详情")],
                        **{"aria-label": f"查看 {parsed['date']} 详情"},
                    ),
                    _box(
                        [
                            _box(
                                [
                                    _node("div", detail_label, **{"class": "qmj-detail-label"}),
                                    _node("code", parsed["detail"], **{"class": "qmj-detail-code"}),
                                ],
                                "qmj-detail-box",
                            )
                        ],
                        "qmj-item-body",
                    ),
                ],
                **{"class": "qmj-item-details"},
            )
        )

    return _box(
        item_children,
        "qmj-item",
        role="listitem",
        **{"data-category": parsed["category"]},
    )


def build_page_view(
    historys: List[Dict[str, Any]],
    credits_overview: Dict[str, Any],
    *,
    enabled: bool = False,
    cron: Optional[str] = None,
    history_days: int = 30,
    now: Optional[datetime] = None,
) -> List[dict]:
    """Build the MoviePilot V3 data dialog view for QmjAutoSign."""
    current_dt = now or datetime.now()
    today_prefix = current_dt.strftime("%Y-%m-%d")

    sorted_history = sorted(historys or [], key=lambda x: str(x.get("date", "")), reverse=True)
    parsed_all = [parse_history_record(item) for item in sorted_history]
    visible_items = parsed_all[:MAX_VISIBLE_HISTORY]

    # Derive current status badge for the header.
    today_success = next(
        (item for item in parsed_all if item["date"].startswith(today_prefix) and item["category"] == "success"),
        None,
    )
    latest_item = parsed_all[0] if parsed_all else None
    if today_success:
        header_badge = _badge("今日已签到", "success")
    elif latest_item and latest_item["category"] == "failed":
        header_badge = _badge("最近签到异常", "error")
    elif enabled:
        header_badge = _badge("定时运行中", "info")
    else:
        header_badge = _badge("未启用", "secondary")

    sub_parts: List[str] = []
    if latest_item and latest_item["date"] != "—":
        sub_parts.append(f"最近执行 {latest_item['date']}")
    else:
        sub_parts.append("尚未执行签到")
    if enabled and cron:
        sub_parts.append(f"周期 {cron}")
    elif not enabled:
        sub_parts.append("自动签到已关闭")

    refresh_btn = _node(
        "VBtn",
        "刷新",
        variant="outlined",
        size="small",
        **{"prepend-icon": "mdi-refresh", "class": "qmj-refresh-btn", "aria-label": "刷新签到状态"},
    )
    refresh_btn["events"] = {"click": {"api": "plugin/page/QmjAutoSign", "method": "GET"}}

    content: List[dict] = [
        _node("style", STYLES),
        _box(
            [
                _box(
                    [
                        _box([_node("h2", "账户与签到概览"), header_badge], "qmj-heading"),
                        _node("div", " · ".join(sub_parts), **{"class": "qmj-subline"}),
                    ],
                    "qmj-header-main",
                ),
                refresh_btn,
            ],
            "qmj-header",
        ),
    ]

    # 1. Account wealth metrics.
    latest_success_raw = next(
        (
            item
            for item in sorted_history
            if any(k in str(item.get("status", "")) for k in ("签到成功", "已签到"))
        ),
        None,
    )
    coins_caption = ""
    prestige_caption = ""
    if latest_success_raw:
        cg = latest_success_raw.get("coins_gain")
        pg = latest_success_raw.get("prestige_gain")
        if _is_meaningful_value(cg):
            coins_caption = f"最近 +{str(cg).strip()}"
        if _is_meaningful_value(pg):
            prestige_caption = f"最近 +{str(pg).strip()}"

    if credits_overview:
        content.append(
            _box(
                [
                    _metric_card("铜币", credits_overview.get("coins_total"), "mdi-cash-multiple", coins_caption),
                    _metric_card("威望", credits_overview.get("prestige_total"), "mdi-medal-outline", prestige_caption),
                    _metric_card("贡献", credits_overview.get("contribution_total"), "mdi-handshake-outline"),
                    _metric_card("发书数", credits_overview.get("books_total"), "mdi-book-open-variant-outline"),
                    _metric_card("综合积分", credits_overview.get("credits_total"), "mdi-trophy-outline"),
                ],
                "qmj-metrics",
                **{"aria-label": "账户财富总览"},
            )
        )
    else:
        content.append(
            _box(
                [
                    _icon("mdi-wallet-outline", size=18),
                    _node("span", "暂无财富数据；开启「领取威望红包」并完成一次签到后将自动同步。"),
                ],
                "qmj-overview-empty",
            )
        )

    # 2. History filter bar and compact list.
    counts = {
        "all": len(visible_items),
        "success": sum(1 for item in visible_items if item["category"] == "success"),
        "failed": sum(1 for item in visible_items if item["category"] == "failed"),
        "skipped": sum(1 for item in visible_items if item["category"] == "skipped"),
    }
    filter_defs = [
        ("all", "全部", counts["all"]),
        ("success", "成功", counts["success"]),
        ("failed", "失败", counts["failed"]),
    ]
    if counts["skipped"] > 0:
        filter_defs.append(("skipped", "跳过", counts["skipped"]))

    filter_nodes = [
        _node(
            "label",
            content=[
                _node(
                    "input",
                    type="radio",
                    name="qmj-history-filter",
                    value=val,
                    checked=(val == "all"),
                    **{"aria-label": f"{title} {cnt} 条"},
                ),
                _node("span", title),
                _node("span", str(cnt), **{"class": "qmj-count"}),
            ],
            **{"class": "qmj-filter"},
        )
        for val, title, cnt in filter_defs
    ]

    total_count = len(parsed_all)
    count_summary = (
        f"共 {total_count} 条 · 显示最近 {len(visible_items)} 条"
        if total_count > len(visible_items)
        else f"共 {total_count} 条记录"
    )
    density_toggle = _node(
        "details",
        content=[
            _node(
                "summary",
                content=[_icon("mdi-format-list-bulleted-square", size=14), _node("span", "紧凑视图")],
            )
        ],
        **{"class": "qmj-density-toggle", "title": "压缩行距，一屏查看更多记录"},
    )

    content.append(
        _box(
            [
                _box(filter_nodes, "qmj-filters", role="radiogroup", **{"aria-label": "筛选签到记录"}),
                _box(
                    [density_toggle, _node("span", count_summary, **{"class": "qmj-hint"})],
                    "qmj-toolbar-meta",
                ),
            ],
            "qmj-section-bar",
        )
    )

    if visible_items:
        content.append(
            _box(
                [_history_row(item) for item in visible_items],
                "qmj-list",
                role="list",
                **{"aria-label": "签到历史记录"},
            )
        )
        empty_filter_copy = {
            "success": "当前显示范围内暂无成功记录",
            "failed": "当前显示范围内暂无失败记录",
            "skipped": "当前显示范围内暂无跳过记录",
        }
        for filter_key, empty_title in empty_filter_copy.items():
            if counts[filter_key] == 0:
                content.append(
                    _box(
                        [
                            _icon("mdi-check-circle-outline", size=26),
                            _node("h3", empty_title),
                            _node("p", "切换上方筛选条件可查看其他状态记录。", **{"class": "qmj-muted"}),
                        ],
                        "qmj-empty qmj-filter-empty",
                        **{"data-filter": filter_key},
                    )
                )
    else:
        content.append(
            _box(
                [
                    _icon("mdi-calendar-blank-outline", size=28),
                    _node("h3", "暂无签到历史"),
                    _node("p", "启用自动签到或在配置页触发「立即运行一次」后，状态与收益将显示在这里。", **{"class": "qmj-muted"}),
                ],
                "qmj-empty",
            )
        )

    content.append(
        _node(
            "p",
            f"保留最近 {history_days} 天历史 · 如需清空可在配置页打开「清空历史记录」并保存，或发送命令 /qmjautosign_clear。",
            **{"class": "qmj-footer"},
        )
    )

    return [_node("VContainer", content=content, **{"class": "qmj-ui pa-0"})]


def _form_toggle(model: str, title: str, hint: str, color: str = "primary", extra_cls: str = "") -> dict:
    control_id = f"qmjautosign-{model}"
    cls = "qmj-toggle" + (f" {extra_cls}" if extra_cls else "")
    return _box(
        [
            _box(
                [
                    _node("label", title, **{"for": control_id}),
                    _node("p", hint, **{"class": "qmj-hint"}),
                ],
                "qmj-toggle-copy",
            ),
            _node(
                "VSwitch",
                model=model,
                id=control_id,
                color=color,
                **{"aria-label": title, "inset": True, "hide-details": True},
            ),
        ],
        cls,
    )


def _form_field(
    component: str,
    model: str,
    label: str,
    hint: str = "",
    full_width: bool = False,
    **props: Any,
) -> dict:
    control_id = f"qmjautosign-{model}"
    children: List[dict] = [
        _node("label", label, **{"for": control_id, "class": "qmj-field-label"}),
        _node(
            component,
            model=model,
            id=control_id,
            **{
                "aria-label": label,
                "variant": "outlined",
                "density": "comfortable",
                "hide-details": "auto",
                "color": "primary",
                **props,
            },
        ),
    ]
    if hint:
        children.append(_node("p", hint, **{"class": "qmj-hint"}))
    return _box(children, "qmj-field qmj-field-full" if full_width else "qmj-field")


def _form_section(title: str, description: str, children: List[dict]) -> dict:
    return _node(
        "section",
        content=[
            _box([_node("h3", title)], "qmj-section-head"),
            _node("p", description, **{"class": "qmj-section-desc"}),
            *children,
        ],
        **{"class": "qmj-section"},
    )


def build_config_form(security_questions: List[Dict[str, str]]) -> Tuple[List[dict], Dict[str, Any]]:
    """Build the MoviePilot V3 settings form and default model for QmjAutoSign."""
    help_items = [
        (
            "自动续期 Cookie",
            "配置用户名与密码后，Cookie 失效时自动通过移动接口重新登录并回写，避免频繁手动抓包。",
        ),
        (
            "Discuz 安全提问",
            "若论坛账号开启了安全提问，请准确选择提问并填写答案；未开启请保持「无安全提问」。",
        ),
        (
            "代理与超时控制",
            "直连 1000qm.vip 波动或频繁超时时，可填写 HTTP/SOCKS 代理并适当调大超时与重试间隔。",
        ),
        (
            "远程快捷命令",
            "支持通过消息渠道发送 /qmjautosign_sign 立即执行一次签到，或发送 /qmjautosign_clear 清空历史记录。",
        ),
    ]

    # Note: FormRender treats bare prop strings matching a key in ``model`` as
    # dynamic lookups. Passing ``"{{ 'password' }}"`` avoids colliding with the
    # ``password`` model key so the input stays properly masked.
    content: List[dict] = [
        _node("style", STYLES),
        _box(
            [
                _box(
                    [
                        _node("h2", "参数设置"),
                        _node(
                            "p",
                            "自动完成阡陌居每日签到与威望红包，支持 Cookie 失效自动登录续期。",
                            **{"class": "qmj-subline"},
                        ),
                    ],
                    "qmj-header-main",
                )
            ],
            "qmj-header",
        ),
        _box(
            [
                _form_toggle("enabled", "启用自动签到", "按设定 Cron 周期后台自动打卡。", color="primary"),
                _form_toggle("notify", "发送签到通知", "通过 MoviePilot 消息渠道推送结果。", color="info"),
                _form_toggle("draw_prestige", "领取威望红包", "顺带申请领取每日威望并同步财富。", color="success"),
            ],
            "qmj-switches",
        ),
        _form_section(
            "账号与鉴权",
            "优先校验已有 Cookie；Cookie 留空或过期时自动使用账号密码续期。",
            [
                _box(
                    [
                        _form_field(
                            "VTextField",
                            "username",
                            "论坛用户名",
                            "配置后 Cookie 失效会自动登录续期。",
                            placeholder="请输入阡陌居账号",
                            **{"prepend-inner-icon": "mdi-account-outline"},
                        ),
                        _form_field(
                            "VTextField",
                            "password",
                            "论坛登录密码",
                            "仅保存在本地插件配置中。",
                            type="{{ 'password' }}",
                            placeholder="请输入阡陌居登录密码",
                            **{"prepend-inner-icon": "mdi-lock-outline"},
                        ),
                        _form_field(
                            "VSelect",
                            "questionid",
                            "安全提问",
                            "未设置请保持「无安全提问」。",
                            items=security_questions,
                            **{"prepend-inner-icon": "mdi-shield-account-outline"},
                        ),
                        _form_field(
                            "VTextField",
                            "answer",
                            "安全提问答案",
                            "仅在设置了安全提问时填写。",
                            placeholder="未开启可留空",
                            **{"prepend-inner-icon": "mdi-key-variant"},
                        ),
                        _form_field(
                            "VTextField",
                            "cookie",
                            "站点 Cookie（可选）",
                            "已填账号密码时可完全留空，系统登录成功后自动回填保存。",
                            full_width=True,
                            placeholder="留空由账号密码自动生成，或手动粘贴完整 Cookie",
                            **{"prepend-inner-icon": "mdi-cookie-outline"},
                        ),
                    ],
                    "qmj-fields",
                )
            ],
        ),
        _form_section(
            "调度与网络参数",
            "控制定时执行频率、请求代理、失败重试策略与历史保留周期。",
            [
                _box(
                    [
                        _form_field(
                            "VCronField",
                            "cron",
                            "签到周期（Cron 表达式）",
                            "默认每天 08:00 执行（0 8 * * *）。",
                        ),
                        _form_field(
                            "VTextField",
                            "proxy",
                            "网络代理（可选）",
                            "直连稳定可留空；支持 http:// 或 socks5://。",
                            placeholder="例如 http://127.0.0.1:7890",
                            **{"prepend-inner-icon": "mdi-web"},
                        ),
                    ],
                    "qmj-fields mb-4",
                ),
                _box(
                    [
                        _form_field(
                            "VTextField",
                            "timeout",
                            "网络超时",
                            type="number",
                            suffix="秒",
                            min=5,
                            max=120,
                            placeholder="20",
                        ),
                        _form_field(
                            "VTextField",
                            "max_retries",
                            "最大重试",
                            type="number",
                            suffix="次",
                            min=0,
                            max=10,
                            placeholder="3",
                        ),
                        _form_field(
                            "VTextField",
                            "retry_interval",
                            "重试间隔",
                            type="number",
                            suffix="秒",
                            min=5,
                            max=600,
                            placeholder="30",
                        ),
                        _form_field(
                            "VTextField",
                            "history_days",
                            "历史保留",
                            type="number",
                            suffix="天",
                            min=1,
                            max=365,
                            placeholder="30",
                        ),
                    ],
                    "qmj-fields qmj-fields-4",
                ),
            ],
        ),
        _form_section(
            "单次动作与维护",
            "以下开关仅在点击「保存」时触发一次，执行后自动复位关闭。",
            [
                _box(
                    [
                        _form_toggle(
                            "onlyonce",
                            "立即运行一次",
                            "保存后 3 秒在后台执行一次签到，随后自动关闭。",
                            color="warning",
                            extra_cls="qmj-toggle-warn",
                        ),
                        _form_toggle(
                            "clear_history",
                            "清空历史记录",
                            "保存时清空所有历史记录与财富缓存，不可撤销。",
                            color="error",
                            extra_cls="qmj-toggle-danger",
                        ),
                    ],
                    "qmj-switches qmj-switches-2",
                )
            ],
        ),
        _node(
            "details",
            content=[
                _node(
                    "summary",
                    content=[_icon("mdi-help-circle-outline", size=17), _node("span", "配置与运行指南")],
                ),
                _box(
                    [
                        _node(
                            "ul",
                            content=[
                                _node(
                                    "li",
                                    content=[
                                        _node("h3", title),
                                        _node("p", desc, **{"class": "qmj-hint mt-1"}),
                                    ],
                                    **{"class": "qmj-help-card"},
                                )
                                for title, desc in help_items
                            ],
                            **{"class": "qmj-help-list"},
                        )
                    ],
                    "qmj-disclosure-body",
                ),
            ],
            **{"class": "qmj-disclosure"},
        ),
        _node("p", "修改设置后，点击配置窗口底部的「保存」生效。", **{"class": "qmj-footer"}),
    ]

    defaults: Dict[str, Any] = {
        "enabled": False,
        "notify": True,
        "onlyonce": False,
        "draw_prestige": False,
        "username": "",
        "password": "",
        "questionid": "0",
        "answer": "",
        "cookie": "",
        "proxy": "",
        "timeout": 20,
        "cron": "0 8 * * *",
        "max_retries": 3,
        "retry_interval": 30,
        "history_days": 30,
        "clear_history": False,
    }
    return [_node("VForm", content=content, **{"class": "qmj-ui qmj-settings"})], defaults
