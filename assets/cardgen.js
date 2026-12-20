/* cardgen.js —— 引文分享卡生成器（canvas 本地生成，零依赖）。
   用法：window.YD.makeCard({title, sub, lines:[...], footer}) → 弹层预览 + 下载 PNG。
   由词条页/书库页/搜索页引用：/tongjian/assets/cardgen.js */
(function () {
  var W = 750, H = 1008;
  var PAPER = "#faf8f2", INK = "#3a362c", DIM = "#8a8578", ZHU = "#b22222", HAIR = "#d8d2c2";
  var FONT = '"PingFang SC","Hiragino Sans GB","Microsoft YaHei UI","Microsoft YaHei",serif';

  function wrap(ctx, text, maxWidth) {
    var lines = [];
    var cur = "";
    for (var i = 0; i < text.length; i++) {
      var ch = text[i];
      if (ctx.measureText(cur + ch).width > maxWidth && cur) { lines.push(cur); cur = ch; }
      else cur += ch;
    }
    if (cur) lines.push(cur);
    return lines;
  }

  function draw(opts) {
    var c = document.createElement("canvas");
    c.width = W; c.height = H;
    var x = c.getContext("2d");
    x.fillStyle = PAPER; x.fillRect(0, 0, W, H);
    /* 双线框 */
    x.strokeStyle = HAIR; x.lineWidth = 2; x.strokeRect(26, 26, W - 52, H - 52);
    x.strokeStyle = "rgba(178,34,34,.5)"; x.lineWidth = 4;
    x.strokeRect(36, 36, W - 72, H - 72);
    /* 竖排标题（右上起） */
    var t = opts.title || "";
    x.fillStyle = INK; x.textAlign = "center"; x.textBaseline = "middle";
    var fs = t.length > 10 ? 40 : 52;
    x.font = "700 " + fs + "px " + FONT;
    var tx = W - 110, ty = 110;
    for (var i = 0; i < t.length && ty < H - 160; i++) {
      x.fillText(t[i], tx, ty); ty += fs + 12;
    }
    /* 朱印 */
    x.fillStyle = ZHU;
    var px = 84, py = H - 132, pw = 62;
    x.fillRect(px, py, pw, pw);
    x.fillStyle = PAPER;
    var pf = Math.floor(pw / 2.6);
    x.font = "700 " + pf + "px " + FONT;
    x.fillText("舆地", px + pw / 2, py + pw * 0.34);
    x.fillText("通鉴", px + pw / 2, py + pw * 0.72);
    /* 正文引文（横排，左下主体区） */
    x.fillStyle = INK;
    x.font = "26px " + FONT;
    var body = (opts.lines || []).join("\n");
    var lines = [];
    body.split("\n").forEach(function (seg) {
      wrap(x, seg, W - 320).forEach(function (l) { lines.push(l); });
    });
    var maxLines = 14;
    if (lines.length > maxLines) { lines = lines.slice(0, maxLines); lines[maxLines - 1] += "……"; }
    var by = H - 190 - (lines.length - 1) * 44;
    x.textAlign = "left";
    for (var j = 0; j < lines.length; j++) x.fillText(lines[j], 88, by + j * 44);
    /* 出处 + 页脚 */
    x.fillStyle = DIM; x.font = "20px " + FONT;
    if (opts.sub) x.fillText(opts.sub, 88, H - 118);
    x.textAlign = "center";
    x.fillText((opts.footer || "舆地通鉴 · 以古籍为证") + " · dengxx.github.io/tongjian", W / 2, H - 64);
    return c;
  }

  function makeCard(opts) {
    var ov = document.createElement("div");
    ov.className = "overlay on";
    var sheet = document.createElement("div");
    sheet.className = "sheet";
    sheet.style.maxWidth = "360px";
    sheet.style.textAlign = "center";
    var url = draw(opts).toDataURL("image/png");
    sheet.innerHTML =
      '<button class="sc" aria-label="关闭">✕</button>' +
      '<h3>引文卡已生成</h3><div class="sm">长按或右键保存图片</div>' +
      '<img src="' + url + '" alt="引文卡" style="max-width:100%;border:1px solid var(--hair);border-radius:4px">' +
      '<div style="margin-top:14px"><a class="sb" download="yudi-card.png" href="' + url + '">下载 PNG</a></div>';
    ov.appendChild(sheet);
    ov.addEventListener("click", function (e) { if (e.target === ov) ov.remove(); });
    sheet.querySelector(".sc").addEventListener("click", function () { ov.remove(); });
    document.body.appendChild(ov);
  }

  window.YD = window.YD || {};
  window.YD.makeCard = makeCard;
})();
