# -*- coding: utf-8 -*-
"""Trang vận hành của edge: trạng thái 4 đèn + nhật ký gói tin MQTT.

Vì sao ở ĐÂY chứ không ở Odoo: trang này phải xem được đúng lúc Odoo hỏng.
Nó đọc thẳng từ MqttConsumer trong bộ nhớ của chính tiến trình này, không
gọi Odoo, không chạm SQLite, không thêm một byte nào lên đường dây. Một
trang chẩn đoán mà chết cùng với thứ nó đang chẩn đoán thì vô dụng.

Hai ô:

    /ops            trang HTML (một file, không CDN — nhà máy có thể không
                    có Internet, và một trang chẩn đoán không được phụ thuộc
                    vào mạng bên ngoài)
    /ops/api/state  JSON, trình duyệt hỏi mỗi giây

Cùng cổng HTTP Basic với /setup (EDGE_SETUP_TOKEN). Khác /healthz — cái đó
đang mở công khai qua domain.
"""
import time

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, JSONResponse

from .settings_api import _check_setup_auth, _is_same_origin

router = APIRouter()

@router.get("/ops", response_class=HTMLResponse)
async def ops_page(request: Request):
    denied = _check_setup_auth(request)
    if denied is not None:
        return denied
    return HTMLResponse(PAGE)


@router.get("/ops/api/state")
async def ops_state(request: Request, since: int = 0):
    denied = _check_setup_auth(request)
    if denied is not None:
        return denied
    agent = request.app.state.agent
    c = agent.mqtt_consumer
    events = [e for e in list(c.traffic) if e["seq"] > since]
    acm = None if getattr(agent, "acm", None) is None else agent.acm.view()
    if acm is not None and getattr(agent, "acm_config", None) is not None:
        acm["config"] = agent.acm_config.status()    # file nguồn cục bộ: trạng thái + lỗi, không nội dung
    if acm is not None:
        acm["nodes"] = agent.acm.nodes_view()        # node ảo + câu trả lời /nodes; không có bí mật
        acm["hub"] = agent.acm.hub_view()            # kết nối hub MQTT: trạng thái, lỗi ngắn, nối lại
        acm["drain"] = agent.acm.drain_view()        # xả outbox: lô đang bay, đã gửi/lọc, ép nối lại
        if getattr(agent, "acm_rows", None) is not None:
            acm["outbox"] = agent.acm_rows.view()    # hàng đo chờ gửi: lô/hàng/byte, hàng bỏ, lỗi flush
    return JSONResponse({
        "now": time.time(),
        "stats": c.stats,
        "lamps": c.lamps,
        "caps": c.caps,
        "events": events,
        "cursor": c.traffic[-1]["seq"] if c.traffic else since,
        "outbox": agent.store.outbox_count(),
        # Profile acm: trạng thái đăng ký + mã kiểm tra (không có khóa). Sau cổng setup-auth;
        # name/note do Odoo đặt nên JS bên dưới chỉ dùng textContent.
        "acm": acm,
    })


@router.post("/ops/acm/reload")
async def ops_acm_reload(request: Request):
    """Nạp lại file nguồn đo cục bộ ngay (không chờ vòng poll 5 s). Cùng cổng Basic với /setup
    + cùng kiểm tra same-origin như setup_post: đây là POST làm đổi cấu hình driver thiết bị."""
    denied = _check_setup_auth(request)
    if denied is not None:
        return denied
    if not _is_same_origin(request):
        return JSONResponse({"ok": False, "error": "rejected: not same-origin"}, status_code=403)
    watcher = getattr(request.app.state.agent, "acm_config", None)
    if watcher is None:
        return JSONResponse({"ok": False, "error": "profile acm không bật"}, status_code=409)
    status = await watcher.reload_now()
    return JSONResponse({"ok": status["state"] == "ok", "config": status})


PAGE = """<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Đèn &amp; gói tin</title>
<style>
  :root {
    --bg:#f6f6f7; --panel:#ffffff; --line:#e3e3e6; --ink:#1c1c1f;
    --muted:#6d6d76; --up:#0a7c5a; --down:#9a5b00; --warn:#b4451a;
    --mono: ui-monospace, "SF Mono", "Cascadia Mono", Menlo, Consolas, monospace;
  }
  @media (prefers-color-scheme: dark) {
    :root:not([data-theme="light"]) {
      --bg:#0f1012; --panel:#17181c; --line:#2a2b31; --ink:#ececed;
      --muted:#8d8f99; --up:#3dd68c; --down:#f0b429; --warn:#ff8a5c;
    }
  }
  * { box-sizing:border-box; }
  html, body { margin:0; }
  body {
    background:var(--bg); color:var(--ink); padding:16px;
    padding-block:calc(16px + env(safe-area-inset-top,0px)) calc(16px + env(safe-area-inset-bottom,0px));
    font:15px/1.5 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
  }
  .wrap { max-width:1000px; margin:0 auto; display:flex; flex-direction:column; gap:16px; }
  header { display:flex; flex-wrap:wrap; align-items:baseline; gap:12px; }
  h1 { font-size:20px; margin:0; letter-spacing:-.01em; }
  .dot { width:9px; height:9px; border-radius:50%; display:inline-block; }
  .sub { color:var(--muted); font-size:13px; }
  .tabs { display:flex; gap:4px; }
  .tabs button {
    background:none; border:1px solid transparent; color:var(--muted);
    padding:6px 12px; border-radius:7px; font:inherit; font-size:14px; cursor:pointer;
  }
  .tabs button[aria-selected="true"] {
    background:var(--panel); border-color:var(--line); color:var(--ink); font-weight:600;
  }
  .lamps { display:grid; grid-template-columns:repeat(auto-fit,minmax(150px,1fr)); gap:12px; }
  .lamp {
    background:var(--panel); border:1px solid var(--line); border-radius:11px;
    padding:14px; display:flex; flex-direction:column; gap:9px;
  }
  .bulb {
    width:40px; height:40px; border-radius:50%;
    border:2px solid var(--line); background:#2a2b31;
  }
  .lamp .name { font-weight:600; }
  .lamp .state { font-size:22px; font-weight:700; letter-spacing:-.02em; }
  .lamp .age { color:var(--muted); font-size:12px; font-variant-numeric:tabular-nums; }
  .cards { display:grid; grid-template-columns:repeat(auto-fit,minmax(118px,1fr)); gap:10px; }
  .card {
    background:var(--panel); border:1px solid var(--line); border-radius:9px; padding:10px 12px;
  }
  .card b { display:block; font-size:19px; font-variant-numeric:tabular-nums; }
  .card span { color:var(--muted); font-size:12px; }
  .logbox { background:var(--panel); border:1px solid var(--line); border-radius:11px; overflow:auto; }
  table { border-collapse:collapse; width:100%; font-family:var(--mono); font-size:12.5px; }
  th, td { text-align:left; padding:6px 10px; border-bottom:1px solid var(--line); white-space:nowrap; }
  th { color:var(--muted); font-weight:600; position:sticky; top:0; background:var(--panel); }
  td.note { white-space:normal; color:var(--muted); }
  .up { color:var(--up); } .down { color:var(--down); }
  .hide { display:none; }
  .foot { color:var(--muted); font-size:12px; }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <h1>Đèn &amp; gói tin</h1>
    <span class="sub"><span class="dot" id="brokerDot"></span> <span id="brokerTxt">đang nối…</span></span>
    <span class="sub" id="nodeTxt"></span>
  </header>

  <section id="acmBox" class="hide">
    <div class="cards" id="acmCards"></div>
    <p class="foot">Odoo V2: đọc <b>mã kiểm tra</b> cho admin Odoo, nó phải khớp với mã trên yêu cầu
       đang chờ trước khi họ duyệt edge này. <span id="acmNote"></span></p>
    <p class="foot">File nguồn đo cục bộ tự nạp lại mỗi 5 giây.
       <button type="button" onclick="reloadAcmConfig()">Nạp lại ngay</button>
       <span id="acmCfgMsg"></span></p>
    <div class="cards" id="acmNodeCards"></div>
    <div class="logbox" style="margin-top:12px; max-height:40vh">
      <table>
        <thead><tr><th>Node</th><th>Tên gửi Odoo</th><th>Trạng thái</th><th>Odoo trả</th>
          <th>Kênh</th><th>Kênh đã đổi tên</th></tr></thead>
        <tbody id="acmNodes"></tbody>
      </table>
    </div>
    <p class="foot">Node ảo = mỗi serial thấy trong số đo. <b>refused</b>/<b>claim</b>: serial đã
       thuộc edge khác hoặc node bị từ chối ở Odoo — xử lý trong Odoo; tên đã gửi không đổi.</p>
  </section>

  <div class="tabs" role="tablist">
    <button role="tab" aria-selected="true"  onclick="tab('lamps')">4 đèn</button>
    <button role="tab" aria-selected="false" onclick="tab('log')">Gói tin</button>
  </div>

  <section id="tab-lamps">
    <div class="lamps" id="lamps"></div>
    <p class="foot">Đây là trạng thái firmware <b>báo</b> đã ghi ra chân GPIO,
       không phải cảm biến đọc ngược từ bóng đèn — không có dây phản hồi nào
       từ đèn về node.</p>
  </section>

  <section id="tab-log" class="hide">
    <div class="cards" id="cards"></div>
    <div class="logbox" style="margin-top:12px; max-height:60vh">
      <table>
        <thead><tr><th>Lúc</th><th>Chiều</th><th>Chủ đề</th><th>Byte</th><th>Nội dung</th></tr></thead>
        <tbody id="log"></tbody>
      </table>
    </div>
    <p class="foot">Mọi gói MQTT đi qua tiến trình này, mới nhất trước.
       Giữ 300 gói gần nhất trong bộ nhớ.</p>
  </section>
</div>

<script>
var cursor = 0, rows = [], shown = 'lamps';

function tab(which) {
  shown = which;
  document.getElementById('tab-lamps').className = which === 'lamps' ? '' : 'hide';
  document.getElementById('tab-log').className   = which === 'log'   ? '' : 'hide';
  var bs = document.querySelectorAll('.tabs button');
  bs[0].setAttribute('aria-selected', which === 'lamps');
  bs[1].setAttribute('aria-selected', which === 'log');
}

function ago(now, ts) {
  if (!ts) return 'chưa có số liệu';
  var d = Math.max(0, now - ts);
  if (d < 60) return d.toFixed(0) + ' giây trước';
  if (d < 3600) return (d / 60).toFixed(0) + ' phút trước';
  return (d / 3600).toFixed(1) + ' giờ trước';
}

function hhmmss(ts) {
  var d = new Date(ts * 1000);
  return d.toTimeString().slice(0, 8) + '.' +
         String(d.getMilliseconds()).padStart(3, '0');
}

var ORDER = ['relay_red', 'relay_yellow', 'relay_green', 'relay_blue', 'relay_15'];
var COLORS = {
  relay_red: '#e5484d', relay_yellow: '#f5d90a', relay_green: '#30a46c',
  relay_blue: '#3b82f6', relay_15: '#8b8d98'
};

function drawLamps(s) {
  var box = document.getElementById('lamps');
  var codes = ORDER.filter(function (c) { return s.lamps[c]; });
  Object.keys(s.lamps).forEach(function (c) {
    if (codes.indexOf(c) < 0) codes.push(c);
  });
  if (!codes.length) {
    box.innerHTML = '<p class="foot">Chưa thấy kênh đèn nào. Node chỉ báo ' +
                    'trạng thái khi có ai ghi vào — bấm một cái switch để nó lên tiếng.</p>';
    return;
  }
  box.innerHTML = codes.map(function (code) {
    var L = s.lamps[code], on = L.v > 0.5, col = COLORS[code] || '#8b8d98';
    return '<div class="lamp">' +
      '<div class="bulb" style="background:' + (on ? col : 'transparent') +
        ';border-color:' + col + ';box-shadow:' + (on ? '0 0 16px ' + col : 'none') + '"></div>' +
      '<div class="name">' + code + '</div>' +
      '<div class="state" style="color:' + (on ? col : 'var(--muted)') + '">' +
        (on ? 'SÁNG' : 'tắt') + '</div>' +
      '<div class="age">' + ago(s.now, L.ts) + '</div>' +
    '</div>';
  }).join('');
}

function drawCards(s) {
  var m = s.stats, c = [
    ['Gói nhận', m.messages], ['Bản ghi', m.items], ['Đẩy vào Odoo', m.forwarded],
    ['Lệnh gửi', m.cmd_sent], ['Chờ gửi lại (mất mạng)', m.cmd_sent_no_conn],
    ['Lệnh đã ack', m.cmd_acked],
    ['Gói hỏng', m.bad], ['Mốc giờ vô lý', m.ts_dropped], ['Outbox', s.outbox]
  ];
  document.getElementById('cards').innerHTML = c.map(function (x) {
    return '<div class="card"><b>' + x[1] + '</b><span>' + x[0] + '</span></div>';
  }).join('');
}

function drawLog() {
  document.getElementById('log').innerHTML = rows.slice(0, 300).map(function (e) {
    var up = e.dir === 'up';
    return '<tr>' +
      '<td>' + hhmmss(e.t) + '</td>' +
      '<td class="' + (up ? 'up' : 'down') + '">' + (up ? '\\u2191 node' : '\\u2193 edge') + '</td>' +
      '<td>' + e.topic + '</td>' +
      '<td style="text-align:right">' + e.bytes + '</td>' +
      '<td class="note">' + (e.note || '') + '</td>' +
    '</tr>';
  }).join('');
}

function drawAcm(a) {
  var box = document.getElementById('acmBox');
  if (!a) { box.className = 'hide'; return; }
  box.className = '';
  var cards = document.getElementById('acmCards');
  cards.textContent = '';
  [['Trạng thái Odoo V2', a.state], ['Mã kiểm tra', a.check_code], ['Mã edge', a.code],
   ['Tên', a.name], ['Lỗi gần nhất', a.error], ['Lần thử sau (giây)', a.next_attempt_s],
   ['File nguồn', a.config ? a.config.state : ''], ['Số nguồn', a.config ? a.config.sources : ''],
   ['Lỗi file nguồn', a.config ? a.config.error : ''],
   ['Hub MQTT', a.hub ? a.hub.state : ''], ['Lỗi hub', a.hub ? a.hub.error : ''],
   ['Hub nối lại (lần)', a.hub ? a.hub.reconnects : ''],
   ['Hàng đã gửi hub (PUBACK)', a.drain ? a.drain.sent_rows : ''],
   ['Hàng đang chờ PUBACK', a.drain ? a.drain.inflight_rows : ''],
   ['Ép nối lại do không PUBACK (lần)', a.drain ? a.drain.forced_reconnects : ''],
   ['Hàng phát lại sau nối lại', a.drain ? a.drain.replayed_rows : ''],
   ['Hàng bỏ (node thu hồi/từ chối)', a.drain ? a.drain.filtered_rows : ''],
   ['Hàng bỏ (lô hỏng không mã hoá được)', a.drain ? a.drain.unsendable_rows : ''],
   ['Lỗi xả outbox', a.drain ? a.drain.error : ''],
   ['Hàng đo chờ gửi', a.outbox ? a.outbox.rows : ''],
   ['Hàng đo đã bỏ (trần outbox)', a.outbox ? a.outbox.dropped : ''],
   ['Hàng đo trong RAM', a.outbox ? a.outbox.pending : ''],
   ['Lỗi ghi outbox', a.outbox ? a.outbox.error : ''],
   ['Hàng đo bị bỏ (tên/giá trị/ts/RAM)', (a.outbox && a.outbox.discarded) ?
      Object.keys(a.outbox.discarded).map(function (k) { return k + ' ' + a.outbox.discarded[k]; })
        .join(', ') : '']
  ].forEach(function (x) {
    var card = document.createElement('div'), b = document.createElement('b'),
        sp = document.createElement('span');
    card.className = 'card';
    b.textContent = (x[1] === '' || x[1] === null || x[1] === undefined) ? '-' : String(x[1]);
    sp.textContent = x[0];
    card.appendChild(b); card.appendChild(sp);
    cards.appendChild(card);
  });
  document.getElementById('acmNote').textContent = a.note || '';
  showNodes(a.nodes);
}

function showNodes(n) {
  var cards = document.getElementById('acmNodeCards'), body = document.getElementById('acmNodes');
  cards.textContent = ''; body.textContent = '';
  if (!n) return;
  var an = n.announce || {};
  [['Announce node', an.state], ['Lỗi announce', an.error], ['Số node', n.total],
   ['Số kênh', n.channels], ['Node bị bỏ (vượt trần)', n.dropped_nodes],
   ['Kênh bị bỏ (vượt trần)', n.dropped_channels], ['Tên sai quy tắc (bỏ)', n.invalid],
   ['Lỗi đọc node đã lưu', n.load_error ? 'có' : '']
  ].forEach(function (x) {
    var card = document.createElement('div'), b = document.createElement('b'),
        sp = document.createElement('span');
    card.className = 'card';
    b.textContent = (x[1] === '' || x[1] === null || x[1] === undefined) ? '-' : String(x[1]);
    sp.textContent = x[0];
    card.appendChild(b); card.appendChild(sp);
    cards.appendChild(card);
  });
  (n.items || []).forEach(function (it) {
    var tr = document.createElement('tr');
    [it.serial, it.acm_serial, it.state, it.answer, it.channels,
     (it.renamed || []).map(function (p) { return p[0] + ' \\u2192 ' + p[1]; }).join(', ')
    ].forEach(function (v) {
      var td = document.createElement('td');
      td.textContent = (v === '' || v === null || v === undefined) ? '-' : String(v);
      tr.appendChild(td);
    });
    body.appendChild(tr);
  });
}

function reloadAcmConfig() {
  var msg = document.getElementById('acmCfgMsg');
  msg.textContent = '…';
  fetch('/ops/acm/reload', { method: 'POST', cache: 'no-store' })
    .then(function (r) {
      // 401/421 trả thân rỗng hoặc không phải JSON: báo mã HTTP thay vì "không gọi được edge".
      return r.json().catch(function () { return { error: 'HTTP ' + r.status }; });
    })
    .then(function (j) {
      msg.textContent = j.ok ? 'đã nạp' : ((j.config && j.config.error) || j.error || 'lỗi');
    })
    .catch(function () { msg.textContent = 'không gọi được edge'; });
}

function poll() {
  fetch('/ops/api/state?since=' + cursor, { cache: 'no-store' })
    .then(function (r) { return r.json(); })
    .then(function (s) {
      cursor = s.cursor;
      var dot = document.getElementById('brokerDot');
      dot.style.background = s.stats.connected ? 'var(--up)' : 'var(--warn)';
      document.getElementById('brokerTxt').textContent =
        s.stats.connected ? 'broker đã nối' : 'MẤT KẾT NỐI BROKER';
      var names = Object.keys(s.stats.online);
      document.getElementById('nodeTxt').textContent = names.map(function (n) {
        return n + (s.stats.online[n] ? ' đang chạy' : ' ĐÃ TẮT') +
               (s.caps[n] ? ' · nhận lệnh qua MQTT' : '');
      }).join(' | ');

      if (s.events.length) {
        rows = s.events.reverse().concat(rows).slice(0, 300);
        if (shown === 'log') drawLog();
      }
      drawLamps(s);
      drawCards(s);
      drawAcm(s.acm);
    })
    .catch(function () {
      document.getElementById('brokerDot').style.background = 'var(--warn)';
      document.getElementById('brokerTxt').textContent = 'không gọi được edge';
    })
    .then(function () { setTimeout(poll, 1000); });
}
poll();
</script>
</body>
</html>
"""
