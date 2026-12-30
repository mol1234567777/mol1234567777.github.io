/* V1.2 单文件 HTML 离线数据引擎（浏览器内复刻 V1.2 服务端筛选/历史/详情/导出 API）
 * 数据由 Python 构建脚本从 SQLite 快照压缩内嵌；点击 HTML 文件即可直接使用。
 * 自选与默认参数使用浏览器 localStorage 持久化；数据更新通过“更新数据.bat”或
 * python main.py collect + python main.py build-html 重新生成 HTML。
 */
(function () {
  "use strict";

  const LS_PARAMS = "astock_v12_screen_params";
  const LS_WATCH = "astock_v12_watchlist";
  const memStore = {};

  function lsGet(key) {
    try { return window.localStorage.getItem(key); } catch (e) { return Object.prototype.hasOwnProperty.call(memStore, key) ? memStore[key] : null; }
  }
  function lsSet(key, val) {
    try { window.localStorage.setItem(key, val); } catch (e) { memStore[key] = val; }
  }
  function lsRemove(key) {
    try { window.localStorage.removeItem(key); } catch (e) { delete memStore[key]; }
  }

  // ------------------------------------------------------------ helpers
  function sf(v) {
    if (v === null || v === undefined || v === "") return null;
    const n = Number(v);
    return Number.isFinite(n) ? n : null;
  }
  function rnd(v, nd) {
    if (v === null || v === undefined) return null;
    const n = Number(v);
    if (!Number.isFinite(n)) return null;
    const f = Math.pow(10, nd == null ? 2 : nd);
    return Math.round((n + (n >= 0 ? Number.EPSILON : -Number.EPSILON)) * f) / f;
  }
  function fmtG(v) {
    const n = Number(v);
    if (!Number.isFinite(n)) return String(v);
    if (Number.isInteger(n)) return String(n);
    return String(Number(n.toPrecision(6)));
  }
  function normalizeStockCode(raw) {
    let s = String(raw == null ? "" : raw).trim().toUpperCase();
    s = s.replace(/^(SH|SZ)[.\-_]?/, "").replace(/[.\-_]?(SH|SZ)$/, "");
    return s;
  }
  function pad2(n) { return n < 10 ? "0" + n : String(n); }
  function nowIso() {
    const d = new Date();
    const off = -d.getTimezoneOffset();
    const sign = off >= 0 ? "+" : "-";
    const ao = Math.abs(off);
    return d.getFullYear() + "-" + pad2(d.getMonth() + 1) + "-" + pad2(d.getDate()) + "T" +
      pad2(d.getHours()) + ":" + pad2(d.getMinutes()) + ":" + pad2(d.getSeconds()) + sign +
      pad2(Math.floor(ao / 60)) + ":" + pad2(ao % 60);
  }

  function csvCell(v) {
    if (v === null || v === undefined) return "";
    let s;
    if (typeof v === "boolean") s = v ? "True" : "False";
    else s = String(v);
    if (typeof v === "string" && (/^\s*[=+@-]/.test(v) || /^[\t\r\n]/.test(v))) s = "'" + s;
    if (/[",\r\n]/.test(s)) return '"' + s.replace(/"/g, '""') + '"';
    return s;
  }
  function csvText(rows) {
    return "﻿" + rows.map(r => r.map(csvCell).join(",")).join("\n") + "\n";
  }

  // ------------------------------------------------------------ payload load
  function b64ToBytes(b64) {
    const bin = window.atob(b64);
    const len = bin.length;
    const bytes = new Uint8Array(len);
    for (let i = 0; i < len; i++) bytes[i] = bin.charCodeAt(i);
    return bytes;
  }
  async function readEmbeddedPayload() {
    const el = document.getElementById("astock-data");
    if (!el) throw new Error("缺少内嵌数据节点 #astock-data");
    const b64 = (el.textContent || "").trim();
    if (!b64) throw new Error("内嵌数据为空");
    const bytes = b64ToBytes(b64);
    if (typeof window.DecompressionStream === "undefined") {
      throw new Error("当前浏览器不支持 DecompressionStream，请使用新版 Edge / Chrome / Firefox 打开");
    }
    const ds = new window.DecompressionStream("gzip");
    const stream = new window.Blob([bytes]).stream().pipeThrough(ds);
    const ab = await new window.Response(stream).arrayBuffer();
    const text = new window.TextDecoder("utf-8").decode(ab);
    return JSON.parse(text);
  }

  // ------------------------------------------------------------ data engine
  function createEngine(P) {
    const cfg = P.cfg || {};
    const DATES = P.dates.slice();
    const D = DATES.length;
    const DATE_IDX = new Map(DATES.map((d, i) => [d, i]));
    const DEFAULTS = Object.assign({}, cfg.screen_default || P.builtin_default_params);
    const LIMITS = cfg.screen_limits || P.param_limits;
    const ORDER = cfg.web_condition_order || P.condition_order || ["price", "first_board", "range", "turnover", "gap", "data"];
    const RESEARCH_WINDOW = cfg.research_window_days || 30;
    const FWD_H = cfg.forward_horizons || [1, 5, 10, 20];
    const B_H = cfg.b_horizons || [5, 10, 20];
    const MAX_OBS = cfg.max_forward_observation_days || 20;
    const EPS = 1e-9;
    const TS_MAP = { n: "normal", s: "suspended", m: "missing", p: "not_listed", u: "unknown" };

    const STOCKS = P.stocks || [];
    const STOCK_MAP = new Map();
    for (const s of STOCKS) STOCK_MAP.set(s.c, s);
    const SORTED_CODES = STOCKS.map(s => s.c).sort();

    // 按日索引核心涨停/官方封板候选
    const hitByDate = new Map();
    const sealedByDate = new Map();
    function hasRaw(r) { return !!r && (r[0] !== null && r[0] !== undefined || r[3] !== null && r[3] !== undefined); }
    function hasAdj(r) { return !!r && (r[9] !== null && r[9] !== undefined || r[12] !== null && r[12] !== undefined); }
    function hasLim(r) {
      if (!r) return false;
      for (let k = 13; k <= 19; k++) if (r[k] !== null && r[k] !== undefined) return true;
      return false;
    }
    for (const s of STOCKS) {
      for (let i = 0; i < D; i++) {
        const r = s.b[i];
        if (!hasLim(r)) continue;
        if (r[13] === 1) {
          const d = DATES[i];
          if (!hitByDate.has(d)) hitByDate.set(d, []);
          hitByDate.get(d).push(s.c);
        }
        if (r[15] === 1) {
          const d = DATES[i];
          if (!sealedByDate.has(d)) sealedByDate.set(d, []);
          sealedByDate.get(d).push(s.c);
        }
      }
    }
    for (const arr of hitByDate.values()) arr.sort();
    for (const arr of sealedByDate.values()) arr.sort();

    function R(s, i) {
      if (!s || i < 0 || i >= D) return null;
      const r = s.b[i];
      return hasRaw(r) ? r : null;
    }
    function A(s, i) {
      if (!s || i < 0 || i >= D) return null;
      const r = s.b[i];
      return hasAdj(r) ? r : null;
    }
    function L(s, i) {
      if (!s || i < 0 || i >= D) return null;
      const r = s.b[i];
      return hasLim(r) ? r : null;
    }
    function tradeStatusAt(s, i) {
      if (!s || i < 0 || i >= D || !s.ts || i >= s.ts.length) return "unknown";
      return TS_MAP[s.ts[i]] || "unknown";
    }
    function statusAt(s, i) {
      const ch = (s && s.st && i >= 0 && i < s.st.length) ? s.st[i] : "n";
      const is_st = ch === "n" ? null : (ch === "1" ? 1 : 0);
      const lsCh = (s && s.ls && i >= 0 && i < s.ls.length) ? s.ls[i] : "L";
      const list_status = lsCh === "P" ? "pre_listing" : "listed";
      const trade_status = tradeStatusAt(s, i);
      const iu = (s && s.iu && i >= 0 && i < s.iu.length && s.iu[i] === "1") ? 1 : 0;
      const name = (s && s.nm && Object.prototype.hasOwnProperty.call(s.nm, String(i))) ? s.nm[String(i)] : (s ? s.n : "");
      let source = "name:" + ((s && s.nm && Object.prototype.hasOwnProperty.call(s.nm, String(i))) ? "limit_up_pool" : "stock_basic_snapshot");
      source += ";st:" + (is_st === null ? "unknown" : "evidence") + ";trade:" + trade_status;
      return {
        name, is_st, list_status, trade_status, in_universe: iu,
        board: s ? s.bd : null, exchange: s ? s.e : null, status_source: source,
      };
    }
    function inUniverse(code, i) {
      const s = STOCK_MAP.get(code);
      if (!s || i < 0 || i >= D) return false;
      const ch = s.st && i < s.st.length ? s.st[i] : "n";
      const ls = s.ls && i < s.ls.length ? s.ls[i] : "L";
      const iu = s.iu && i < s.iu.length ? s.iu[i] : "0";
      return iu === "1" && ch === "0" && ls === "L";
    }
    function sealAt(code, i) {
      const byStock = P.seals && P.seals[code];
      if (!byStock) return null;
      const rec = byStock[String(i)];
      if (!rec) return null;
      return {
        sealing_status: rec[0], closed_at_limit: rec[1], sealed_limit_up: rec[2],
        broken_limit_up: rec[3], resealed: rec[4], one_word: rec[5],
        open_num: rec[6], limit_up_type: rec[7], high_days: rec[8],
      };
    }

    // -------------------------------------------------------- params
    function truthy(value, def) {
      if (value === null || value === undefined) return def ? 1 : 0;
      if (typeof value === "boolean") return value ? 1 : 0;
      const s = String(value).trim().toLowerCase();
      if (["0", "false", "no", "off", "n", ""].indexOf(s) >= 0) return 0;
      if (["1", "true", "yes", "on", "y"].indexOf(s) >= 0) return 1;
      return def ? 1 : 0;
    }
    function normalizeParams(raw) {
      raw = raw || {};
      function num(key) {
        const val = (raw[key] !== undefined && raw[key] !== null && raw[key] !== "") ? raw[key] : DEFAULTS[key];
        const f = Number(val);
        if (!Number.isFinite(f)) throw new Error("参数 " + key + " 必须是数字");
        const lim = LIMITS[key] || [-Infinity, Infinity];
        return Math.min(Math.max(f, lim[0]), lim[1]);
      }
      const p = {
        friction_days: Math.round(num("friction_days")),
        first_board_days: Math.round(num("first_board_days")),
        max_range: rnd(num("max_range"), 4),
        min_turnover: rnd(num("min_turnover"), 3),
        max_turnover: rnd(num("max_turnover"), 3),
        min_price: rnd(num("min_price"), 3),
        max_price: rnd(num("max_price"), 3),
        require_no_gap: truthy(raw.require_no_gap, true),
        exclude_errors: truthy(raw.exclude_errors, true),
      };
      if (p.min_turnover > p.max_turnover) throw new Error("换手率下限不能大于上限");
      if (p.min_price > p.max_price) throw new Error("价格下限不能大于上限");
      return p;
    }
    function paramsKey(p) {
      return ["friction_days", "first_board_days", "max_range", "min_turnover", "max_turnover", "min_price", "max_price", "require_no_gap", "exclude_errors"]
        .map(k => k + "=" + p[k]).join("&");
    }
    function webConditionLabel(key, p) {
      if (key === "price") return "价格 " + fmtG(p.min_price) + "~" + fmtG(p.max_price) + " 元";
      if (key === "first_board") return p.first_board_days + "日首板";
      if (key === "range") return "振幅比 ≤" + fmtG(p.max_range);
      if (key === "turnover") return "均换手 " + fmtG(p.min_turnover) + "%~" + fmtG(p.max_turnover) + "%";
      if (key === "gap") return p.require_no_gap ? "无向上跳空" : "无跳空（未要求）";
      if (key === "data") return p.exclude_errors ? "数据完整" : "数据（未排除异常）";
      return key;
    }
    function getSavedParams() {
      const raw = lsGet(LS_PARAMS);
      if (!raw) return null;
      try {
        const obj = JSON.parse(raw);
        if (!obj || typeof obj !== "object") return null;
        return normalizeParams(obj);
      } catch (e) { return null; }
    }
    function effectiveParams() {
      const saved = getSavedParams();
      if (saved) return { params: saved, source: "saved", saved };
      return { params: normalizeParams(DEFAULTS), source: "builtin", saved: null };
    }

    // -------------------------------------------------------- as-of errors
    const asofCache = new Map();
    function validOhlc(o, h, l, c) {
      const vals = [o, h, l, c].map(sf);
      if (vals.some(v => v === null || v <= 0)) return false;
      const [oo, hh, ll, cc] = vals;
      return ll <= Math.min(oo, cc) + EPS && hh >= Math.max(oo, cc) - EPS;
    }
    function daysLabel(idxs) {
      const labels = idxs.slice(0, 3).map(j => j < DATES.length ? DATES[j] : String(j));
      let out = labels.join("、");
      let suffix = idxs.length > 3 ? " 等" : "";
      return out + suffix;
    }
    function asofErrors(s, i, needHist) {
      const key = s.c + "|" + i + "|" + needHist;
      if (asofCache.has(key)) return asofCache.get(key);
      const result = computeAsofErrors(s, i, needHist);
      asofCache.set(key, result);
      return result;
    }
    function computeAsofErrors(s, i, needHist) {
      if (i < 0 || i >= D) return ["信号日无有效行情"];
      const start = Math.max(0, i - needHist);
      const missingSuspended = [], missingUnknown = [], badRawOhlc = [], badAdjOhlc = [], missingAdj = [],
        badVolume = [], badAmount = [], missingTurnover = [], badTurnover = [];
      for (let j = start; j <= i; j++) {
        const r = R(s, j);
        const a = A(s, j);
        if (r === null) {
          if (tradeStatusAt(s, j) === "suspended") missingSuspended.push(j);
          else missingUnknown.push(j);
          continue;
        }
        if (!validOhlc(r[0], r[1], r[2], r[3])) badRawOhlc.push(j);
        const vol = sf(r[4]), amt = sf(r[5]);
        if (vol === null || vol <= 0) badVolume.push(j);
        if (amt === null || amt < 0) badAmount.push(j);
        const turn = sf(r[6]);
        if (turn === null) missingTurnover.push(j);
        else if (turn < 0 || turn > 100) badTurnover.push(j);
        if (a === null) missingAdj.push(j);
        else if (!validOhlc(a[9], a[10], a[11], a[12])) badAdjOhlc.push(j);
      }
      const errors = [];
      if (missingSuspended.length) errors.push(`窗口内停牌 ${missingSuspended.length} 个交易日（${daysLabel(missingSuspended)}），无法计算完整指标`);
      if (missingUnknown.length) errors.push(`窗口内缺少 ${missingUnknown.length} 个交易日行情且无法确认停牌（${daysLabel(missingUnknown)}）`);
      if (missingAdj.length) errors.push(`窗口内缺少 ${missingAdj.length} 个交易日前复权行情（${daysLabel(missingAdj)}）`);
      if (badRawOhlc.length) errors.push(`不复权 OHLC 异常 ${badRawOhlc.length} 个交易日（${daysLabel(badRawOhlc)}）`);
      if (badAdjOhlc.length) errors.push(`前复权 OHLC 异常 ${badAdjOhlc.length} 个交易日（${daysLabel(badAdjOhlc)}）`);
      if (badVolume.length) errors.push(`成交量缺失或≤0 ${badVolume.length} 个交易日（${daysLabel(badVolume)}）`);
      if (badAmount.length) errors.push(`成交额缺失或为负 ${badAmount.length} 个交易日（${daysLabel(badAmount)}）`);
      if (missingTurnover.length) errors.push(`换手率缺失 ${missingTurnover.length} 个交易日（${daysLabel(missingTurnover)}）`);
      if (badTurnover.length) errors.push(`换手率超出 0~100% ${badTurnover.length} 个交易日（${daysLabel(badTurnover)}）`);
      return errors;
    }

    // -------------------------------------------------------- research indicators
    function linearSlope(values) {
      const n = values.length;
      if (n < 2) return null;
      const xm = (n - 1) / 2.0;
      let ysum = 0;
      for (let i = 0; i < n; i++) ysum += values[i];
      const ym = ysum / n;
      let denom = 0, numer = 0;
      for (let i = 0; i < n; i++) {
        const dx = i - xm;
        denom += dx * dx;
        numer += dx * (values[i] - ym);
      }
      if (denom <= 0) return null;
      return numer / denom;
    }
    function computeResearch(s, i, tradeVolume, tradeAmount) {
      const res = {
        lr_slope_30: null, lr_slope_30_pct: null, close_std_30: null, close_std_30_pct: null,
        avg_volume_30: null, avg_amount_30: null, vol_ratio_30: null, amount_ratio_30: null,
      };
      const start = i - RESEARCH_WINDOW;
      if (i < RESEARCH_WINDOW || start < 0) return res;
      const closes = [];
      for (let j = start; j < i; j++) {
        const a = A(s, j);
        if (!a) return res;
        const v = sf(a[12]);
        if (v === null || v <= 0) return res;
        closes.push(v);
      }
      const slope = linearSlope(closes);
      let sum = 0;
      for (const v of closes) sum += v;
      const meanClose = sum / RESEARCH_WINDOW;
      let varSum = 0;
      for (const v of closes) varSum += (v - meanClose) * (v - meanClose);
      const std = Math.sqrt(varSum / RESEARCH_WINDOW);
      res.lr_slope_30 = slope !== null ? rnd(slope, 6) : null;
      res.lr_slope_30_pct = (slope !== null && meanClose > 0) ? rnd(slope / meanClose * 100.0, 4) : null;
      res.close_std_30 = rnd(std, 4);
      res.close_std_30_pct = meanClose > 0 ? rnd(std / meanClose * 100.0, 4) : null;
      const vols = [], amts = [];
      for (let j = start; j < i; j++) {
        const r = R(s, j);
        if (!r) return res;
        const v = sf(r[4]), a = sf(r[5]);
        if (v === null || v < 0 || a === null || a < 0) return res;
        vols.push(v); amts.push(a);
      }
      let vs = 0, as_ = 0;
      for (let k = 0; k < RESEARCH_WINDOW; k++) { vs += vols[k]; as_ += amts[k]; }
      const avgVol = vs / RESEARCH_WINDOW, avgAmt = as_ / RESEARCH_WINDOW;
      res.avg_volume_30 = rnd(avgVol, 2);
      res.avg_amount_30 = rnd(avgAmt, 2);
      if (tradeVolume !== null && avgVol > 0) res.vol_ratio_30 = rnd(tradeVolume / avgVol, 4);
      if (tradeAmount !== null && avgAmt > 0) res.amount_ratio_30 = rnd(tradeAmount / avgAmt, 4);
      return res;
    }

    // -------------------------------------------------------- evaluate conditions
    const HARD_KEYS = ["price", "first_board", "range", "turnover", "gap", "data"];
    const NO_LIMIT_RULES = new Set(["ipo_no_limit_first_5d"]);
    function limitState(lim) {
      if (!lim) return "unknown";
      const hit = lim[13];
      if (hit === 1) return "limit";
      if (hit === 0) return "not_limit";
      if (hit === null || hit === undefined) {
        if (lim[20] && NO_LIMIT_RULES.has(lim[20])) return "not_applicable";
        return "unknown";
      }
      return "unknown";
    }
    function evaluateConditions(code, i, p, stockName, asofErr, universeEligible) {
      const s = STOCK_MAP.get(code);
      const raw = R(s, i);
      if (!raw) return null;
      const lim = L(s, i);
      const todayState = limitState(lim);
      const hit = todayState === "limit";
      const hitRaw = (lim && lim[13] !== undefined) ? lim[13] : null;
      const closed_at_limit = lim ? lim[14] : null;
      const sealed_limit_up = lim ? lim[15] : null;
      const legacy_is_limit_up = lim ? lim[19] : null;
      const open_ = sf(raw[0]), high = sf(raw[1]), low = sf(raw[2]), close = sf(raw[3]);
      if (open_ === null || high === null || low === null || close === null) {
        throw new Error("信号日 OHLC 缺失");
      }
      const volume = sf(raw[4]), amount = sf(raw[5]), turnover_today = sf(raw[6]), pct_change = sf(raw[7]);
      const fr = Math.trunc(p.friction_days), fb = Math.trunc(p.first_board_days);
      const needHist = Math.max(fr, fb);
      const m = {
        close: rnd(close, 2),
        pct_change: pct_change !== null ? rnd(pct_change, 2) : null,
        amount: amount !== null ? rnd(amount, 2) : null,
        turnover_today: turnover_today !== null ? rnd(turnover_today, 3) : null,
      };
      const checks = {};
      const texts = {};
      const price_ok = close >= p.min_price - EPS && close <= p.max_price + EPS;
      checks.price = price_ok;
      texts.price = `收盘 ${close.toFixed(2)} 元 · 区间 ${fmtG(p.min_price)}~${fmtG(p.max_price)} 元`;

      const rangeHistOk = i >= fr;
      const firstHistOk = i >= fb - 1;
      let h30 = null, l30 = null, r30 = null, avg_t = null, lc = null;
      let first_board_known = false;
      const unknown_limit_days = [];
      const not_applicable_days = [];
      let range_ok = false, turn_ok = false, first_ok = false;
      if (rangeHistOk) {
        const highs = [], lows = [], turns = [];
        let bad_adj = false, bad_turn = false;
        for (let j = i - fr; j < i; j++) {
          const a = A(s, j);
          const rj = R(s, j);
          if (!a) bad_adj = true;
          else {
            const ah = sf(a[10]), al = sf(a[11]);
            if (ah === null || al === null || ah <= 0 || al <= 0 || ah < al) bad_adj = true;
            else { highs.push(ah); lows.push(al); }
          }
          if (!rj) bad_turn = true;
          else {
            const tv = sf(rj[6]);
            if (tv === null || tv < 0 || tv > 100) bad_turn = true;
            else turns.push(tv);
          }
        }
        if (!bad_adj && highs.length === fr) {
          h30 = Math.max.apply(null, highs);
          l30 = Math.min.apply(null, lows);
          r30 = l30 > 0 ? h30 / l30 : null;
        }
        if (r30 === null) {
          range_ok = false;
          texts.range = "前复权窗口数据不足或无效，无法计算";
        } else {
          range_ok = r30 <= p.max_range + EPS;
          texts.range = `振幅比 ${r30.toFixed(3)}（H30 ${h30.toFixed(2)} / L30 ${l30.toFixed(2)}，阈值 ≤${fmtG(p.max_range)}）`;
        }
        if (bad_turn || turns.length !== fr) {
          turn_ok = false;
          texts.turnover = `近 ${fr} 日换手率存在缺失或越界，按规则标记异常`;
        } else {
          let ts = 0;
          for (const t of turns) ts += t;
          avg_t = ts / fr;
          turn_ok = avg_t >= p.min_turnover - EPS && avg_t <= p.max_turnover + EPS;
          texts.turnover = `均值 ${avg_t.toFixed(2)}%（区间 ${fmtG(p.min_turnover)}%~${fmtG(p.max_turnover)}%）`;
        }
      } else {
        range_ok = false; turn_ok = false;
        const lack = `前置历史不足（需 ${fr} 个历史交易日，当前仅 ${i} 个）`;
        texts.range = lack; texts.turnover = lack;
      }
      if (firstHistOk) {
        let prior_lu = 0;
        for (let j = i - fb + 1; j < i; j++) {
          const lj = L(s, j);
          const st = limitState(lj);
          if (st === "unknown") {
            unknown_limit_days.push(j >= 0 && j < DATES.length ? DATES[j] : String(j));
          } else if (st === "not_applicable") {
            not_applicable_days.push(j >= 0 && j < DATES.length ? DATES[j] : String(j));
          } else if (st === "limit") prior_lu += 1;
        }
        if (todayState === "unknown") {
          first_ok = false;
          first_board_known = false;
          texts.first_board = "当日涨停状态未知，无法进行首板判断";
        } else if (unknown_limit_days.length) {
          first_ok = false;
          first_board_known = false;
          const preview = unknown_limit_days.slice(0, 3).join("、") + (unknown_limit_days.length > 3 ? " 等" : "");
          texts.first_board = `近 ${fb} 个交易日有 ${unknown_limit_days.length} 日历史涨停状态未知（${preview}），无法确认首板`;
        } else {
          first_board_known = true;
          lc = prior_lu + (todayState === "limit" ? 1 : 0);
          first_ok = todayState === "limit" && lc === 1;
          if (todayState === "limit") {
            let sealNote = "";
            if (sealed_limit_up === 1) sealNote = "，官方涨停池已确认封板";
            else if (sealed_limit_up === 0) sealNote = "，官方涨停池未收录（与收盘价口径不同）";
            else if (sealed_limit_up === null) sealNote = "，官方涨停池未校验";
            texts.first_board = `近 ${fb} 个交易日收盘涨停 ${lc} 次` + (lc === 1 ? "" : "（非首板）") + sealNote;
          } else if (todayState === "not_applicable") {
            texts.first_board = `当日无涨跌幅限制，不计为涨停 · 近 ${fb} 日涨停 ${lc} 次`;
          } else {
            texts.first_board = `当日未收盘涨停 · 近 ${fb} 日涨停 ${lc} 次`;
          }
        }
      } else {
        first_ok = false; first_board_known = false;
        texts.first_board = `前置历史不足（需 ${fb - 1} 个历史交易日，当前仅 ${i} 个）`;
      }
      checks.range = range_ok; checks.turnover = turn_ok; checks.first_board = first_ok;

      const prev = i > 0 ? R(s, i - 1) : null;
      const prev_high = prev ? sf(prev[1]) : null;
      if (!p.require_no_gap) {
        checks.gap = true;
        texts.gap = "未启用（当前未要求）";
      } else if (low === null || prev_high === null) {
        checks.gap = false;
        texts.gap = low === null ? "信号日最低价缺失或无效，无法判断跳空" : "前一日行情/最高价缺失或无效，无法判断跳空";
      } else {
        const gap_ok = low <= prev_high + EPS;
        checks.gap = gap_ok;
        texts.gap = gap_ok ? `今低 ${low.toFixed(2)} ≤ 昨高 ${prev_high.toFixed(2)}，未向上跳空`
          : `今低 ${low.toFixed(2)} > 昨高 ${prev_high.toFixed(2)}，向上跳空未回补`;
      }

      const err_msgs = Array.isArray(asofErr) ? asofErr.slice() : [];
      const data_ok = err_msgs.length === 0;
      let data_text;
      if (err_msgs.length) {
        data_text = "存在数据异常：" + err_msgs.slice(0, 2).map(msg => String(msg).slice(0, 90)).join("；");
      } else data_text = "信号日及之前窗口数据完整（不含未来日期）";
      if (!p.exclude_errors) {
        checks.data = true; data_text += "（当前未排除）";
      } else checks.data = data_ok;
      texts.data = data_text;

      const research = computeResearch(s, i, volume, amount);
      const conditions = ORDER.map(key => ({
        key, label: webConditionLabel(key, p), passed: !!checks[key], text: texts[key],
        unknown: key === "first_board" && !first_board_known,
        disabled: key === "gap" && !p.require_no_gap,
      }));
      const eligible = !!(universeEligible && hit && HARD_KEYS.every(k => checks[k]));
      const hitValue = todayState === "limit" ? true : ((todayState === "not_limit" || todayState === "not_applicable") ? false : null);
      Object.assign(m, {
        r30: r30 !== null ? rnd(r30, 4) : null,
        h30: h30 !== null ? rnd(h30, 4) : null,
        l30: l30 !== null ? rnd(l30, 4) : null,
        avg_turnover: avg_t !== null ? rnd(avg_t, 3) : null,
        limit_count: lc, first_board_known,
        unknown_limit_days: unknown_limit_days.slice(),
        not_applicable_limit_days: not_applicable_days.slice(),
        today_limit_state: todayState,
        prev_high: prev_high !== null ? rnd(prev_high, 2) : null,
        low: rnd(low, 2), high: rnd(high, 2), open: rnd(open_, 2),
        hit_limit_up: hitRaw, closed_at_limit, sealed_limit_up, legacy_is_limit_up,
      }, research);
      return {
        code, name: stockName, trade_date: i < DATES.length ? DATES[i] : null,
        is_limit_up: hitValue, hit_limit_up: hitValue, closed_at_limit, sealed_limit_up, legacy_is_limit_up,
        limit_state: todayState,
        universe_eligible: !!universeEligible,
        first_board_known, unknown_limit_days: unknown_limit_days.slice(),
        eligible, metrics: m, checks, conditions,
        fail_count: conditions.filter(c => !c.passed).length,
      };
    }

    function errorEvaluation(code, i, p, exc) {
      const s = STOCK_MAP.get(code);
      if (!s || i < 0 || i >= D) return null;
      const st = statusAt(s, i);
      const name = st.name || s.n || code;
      const msg = "单股数据异常：" + ((exc && exc.name) ? exc.name : "Error") + ": " + ((exc && exc.message) ? exc.message : String(exc));
      const conditions = ORDER.map(k => ({
        key: k, label: webConditionLabel(k, p), passed: false,
        text: k === "data" ? msg : "单股数据异常，未完成条件评估", unknown: k !== "data",
      }));
      const checks = {};
      for (const k of ORDER) checks[k] = false;
      return {
        code, name, trade_date: (i >= 0 && i < D) ? DATES[i] : null,
        is_limit_up: false, hit_limit_up: false, closed_at_limit: null, sealed_limit_up: null,
        legacy_is_limit_up: null, universe_eligible: false, first_board_known: false,
        unknown_limit_days: [], eligible: false, metrics: {},
        checks, conditions, fail_count: ORDER.length,
        evaluation_error: msg, asof_errors: [msg], sealing: null,
        stock_status: { name, is_st: null, list_status: null, trade_status: null, in_universe: 0, board: s.bd, exchange: s.e, status_source: "error_fallback" },
      };
    }
    function evaluateImpl(code, i, p) {
      const s = STOCK_MAP.get(code);
      if (!s || i < 0 || i >= D) return null;
      if (!R(s, i)) return null;
      const st = statusAt(s, i);
      const stockName = st.name || s.n;
      const universeEligible = inUniverse(code, i);
      const fr = Math.trunc(p.friction_days), fb = Math.trunc(p.first_board_days);
      const needHist = Math.max(fr, fb);
      const asofErr = asofErrors(s, i, needHist);
      const ev = evaluateConditions(code, i, p, stockName, asofErr, universeEligible);
      if (!ev) return null;
      ev.sealing = sealAt(code, i);
      ev.asof_errors = asofErr;
      ev.stock_status = {
        name: st.name, is_st: st.is_st, list_status: st.list_status, trade_status: st.trade_status,
        in_universe: st.in_universe, board: st.board, exchange: st.exchange, status_source: st.status_source,
      };
      return ev;
    }
    function evaluateStock(code, i, p) {
      try { return evaluateImpl(code, i, p); }
      catch (exc) { return errorEvaluation(code, i, p, exc); }
    }

    // -------------------------------------------------------- forward returns
    function missingKind(s, j) {
      if (j < 0) return "missing_bar";
      if (j >= D || !R(s, j) || !A(s, j)) {
        return tradeStatusAt(s, j) === "suspended" ? "suspended" : "missing_bar";
      }
      return null;
    }
    function intervalStatus(s, start, end) {
      for (let j = start; j <= end; j++) {
        const kind = missingKind(s, j);
        if (kind !== null) return kind;
      }
      return "complete";
    }
    function computeForward(code, i) {
      const s = STOCK_MAP.get(code);
      if (!s) throw new Error("未知股票 " + code);
      const base = A(s, i);
      const baseClose = base ? sf(base[12]) : null;
      const obsEnd = i + MAX_OBS;
      const fwdBars = Math.max(0, Math.min(D - 1, obsEnd) - i);
      const a_values = {}, a_status = {};
      for (const h of FWD_H) {
        const exitIdx = i + h, key = String(h);
        if (exitIdx >= D) { a_status[key] = "window_insufficient"; a_values[h] = null; continue; }
        if (baseClose === null || baseClose <= 0) { a_status[key] = "missing_bar"; a_values[h] = null; continue; }
        const st = intervalStatus(s, i, exitIdx);
        if (st !== "complete") { a_status[key] = st; a_values[h] = null; continue; }
        const ex = A(s, exitIdx);
        const exitClose = ex ? sf(ex[12]) : null;
        if (exitClose === null || exitClose <= 0) { a_status[key] = "missing_bar"; a_values[h] = null; continue; }
        a_status[key] = "complete";
        a_values[h] = (exitClose / baseClose - 1.0) * 100.0;
      }
      let obsBars = 0;
      let obsStatus = obsEnd >= D ? "window_insufficient" : "complete";
      if (obsEnd < D) {
        obsStatus = intervalStatus(s, i + 1, obsEnd);
      } else {
        const availableEnd = D - 1;
        if (availableEnd >= i + 1) {
          const st = intervalStatus(s, i + 1, availableEnd);
          if (st !== "complete") obsStatus = st;
        }
        obsBars = Math.max(0, availableEnd - i);
      }
      if (obsStatus === "complete") obsBars = MAX_OBS;
      const obsComplete = obsStatus === "complete";
      let maxGain = null, maxDd = null;
      if (baseClose !== null && baseClose > 0 && i + 1 < D) {
        const highs = [], lows = [];
        for (let j = i + 1; j < Math.min(D, obsEnd + 1); j++) {
          const a = A(s, j);
          if (!a) continue;
          const h = sf(a[10]), l = sf(a[11]);
          if (h !== null) highs.push(h);
          if (l !== null) lows.push(l);
        }
        if (highs.length) maxGain = (Math.max.apply(null, highs) / baseClose - 1.0) * 100.0;
        if (lows.length) maxDd = (Math.min.apply(null, lows) / baseClose - 1.0) * 100.0;
      }
      let subsequent = 0;
      for (let j = i + 1; j < Math.min(D, obsEnd + 1); j++) {
        const lj = L(s, j);
        if (lj && lj[13] === 1) subsequent += 1;
      }
      const b_values = {}, b_status = {};
      for (const h of B_H) { b_values[h] = null; b_status[String(h)] = "window_insufficient"; }
      let tradable = false;
      let entryStatus = "window_insufficient";
      let entryNote = "";
      let entryDate = null;
      let entryPrice = null;
      const nxt = i + 1;
      if (nxt >= D) {
        entryStatus = "window_insufficient";
        entryNote = "信号位于数据窗口最后一个交易日，窗口不足，无次日行情";
      } else {
        const nDate = nxt < DATES.length ? DATES[nxt] : String(nxt);
        entryDate = nDate;
        const kind = missingKind(s, nxt);
        if (kind !== null) {
          entryStatus = kind;
          entryNote = kind === "suspended" ? `次日 ${nDate} 停牌，无法按开盘价买入` : `次日 ${nDate} 无行情（缺失），无法按开盘价买入`;
        } else {
          const nRaw = R(s, nxt), nAdj = A(s, nxt), nLim = L(s, nxt);
          const nOpen = nAdj ? sf(nAdj[9]) : null;
          const nextState = limitState(nLim);
          const nextLimitKnown = nextState !== "unknown";
          if (!nextLimitKnown) {
            entryStatus = "limit_status_unknown";
            entryNote = `次日 ${nDate} 涨停状态未知，无法确认是否可交易`;
          } else {
            const nHit = nextState === "limit";
            const ro = sf(nRaw[0]), rh = sf(nRaw[1]), rl = sf(nRaw[2]);
            const ao = sf(nAdj[9]), ah = sf(nAdj[10]), al = sf(nAdj[11]);
            const rawFlat = ro !== null && rh !== null && rl !== null && Math.abs(ro - rh) < 1e-6 && Math.abs(ro - rl) < 1e-6;
            const adjFlat = ao !== null && ah !== null && al !== null && Math.abs(ao - ah) < 1e-6 && Math.abs(ao - al) < 1e-6;
            const oneWord = !!(rawFlat && adjFlat && nHit);
            if (oneWord) {
              entryStatus = "one_word_limit";
              entryNote = `次日 ${nDate} 一字涨停，无法按开盘价买入`;
            } else if (nOpen === null || nOpen <= 0) {
              entryStatus = "missing_bar";
              entryNote = `次日 ${nDate} 开盘价缺失`;
            } else {
              tradable = true;
              entryStatus = "tradable";
              entryPrice = nOpen;
              entryNote = `次日 ${nDate} 开盘价买入`;
              for (const h of B_H) {
                const key = String(h);
                const exitIdx = i + h;
                if (exitIdx >= D) { b_status[key] = "window_insufficient"; continue; }
                const st = intervalStatus(s, nxt, exitIdx);
                if (st !== "complete") { b_status[key] = st; continue; }
                const ex = A(s, exitIdx);
                const exitClose = ex ? sf(ex[12]) : null;
                if (exitClose === null || exitClose <= 0) { b_status[key] = "missing_bar"; continue; }
                b_status[key] = "complete";
                b_values[h] = (exitClose / entryPrice - 1.0) * 100.0;
              }
            }
          }
        }
      }
      if (!tradable) {
        for (const h of B_H) b_status[String(h)] = entryStatus;
      }
      const r2 = v => (v === null || v === undefined) ? null : Math.round(Number(v) * 100) / 100;
      const out = {
        r1: r2(a_values[1]), r5: r2(a_values[5]), r10: r2(a_values[10]), r20: r2(a_values[20]),
        a_status,
        max_gain: r2(maxGain), max_drawdown: r2(maxDd),
        max_gain_observation_complete: obsComplete, max_drawdown_observation_complete: obsComplete,
        observation_status: obsStatus, observation_bars: obsBars,
        observation_required_bars: MAX_OBS,
        subsequent_limit_ups: subsequent,
        subsequent_limit_ups_complete: obsComplete,
        fwd_bars: fwdBars,
        tradable, entry_status: entryStatus, entry_note: entryNote,
        entry_date: entryDate, entry_price_qfq: entryPrice !== null ? rnd(entryPrice, 4) : null,
        b5: r2(b_values[5]), b10: r2(b_values[10]), b20: r2(b_values[20]),
        b_status,
      };
      return out;
    }
    function errorForward(exc) {
      const msg = "单股数据异常：" + ((exc && exc.name) ? exc.name : "Error") + ": " + ((exc && exc.message) ? exc.message : String(exc));
      const a_status = {}, b_status = {};
      for (const h of FWD_H) a_status[String(h)] = "error";
      for (const h of B_H) b_status[String(h)] = "error";
      return {
        r1: null, r5: null, r10: null, r20: null, a_status,
        max_gain: null, max_drawdown: null,
        max_gain_observation_complete: false, max_drawdown_observation_complete: false,
        observation_status: "error", observation_bars: 0, observation_required_bars: MAX_OBS,
        subsequent_limit_ups: 0, subsequent_limit_ups_complete: false, fwd_bars: 0,
        tradable: false, entry_status: "error", entry_note: msg,
        entry_date: null, entry_price_qfq: null,
        b5: null, b10: null, b20: null, b_status, forward_error: msg,
      };
    }
    function forwardSafe(code, i) {
      try { return computeForward(code, i); }
      catch (exc) { return errorForward(exc); }
    }

    // -------------------------------------------------------- screen / history
    const screenCache = new Map();
    const historyCache = new Map();
    function cacheGet(cache, key) { return cache.has(key) ? cache.get(key) : null; }
    function cachePut(cache, key, val) {
      while (cache.size >= 24 && !cache.has(key)) cache.delete(cache.keys().next().value);
      cache.set(key, val);
    }
    function screen(tradeDate, params) {
      const p = normalizeParams(params);
      if (!DATE_IDX.has(tradeDate)) throw new Error(`日期 ${tradeDate} 不在当前数据窗口 ${P.window_start} ~ ${P.trade_date} 内`);
      const ck = "screen|" + tradeDate + "|" + paramsKey(p);
      const cached = cacheGet(screenCache, ck);
      if (cached) return cached;
      const i = DATE_IDX.get(tradeDate);
      const fr = Math.trunc(p.friction_days), fb = Math.trunc(p.first_board_days);
      const need = Math.max(fr, fb);
      const historyReady = i >= need;
      const minReadyDate = need < D ? DATES[need] : null;
      const codes = (hitByDate.get(tradeDate) || []).filter(c => inUniverse(c, i));
      const evaluated = [];
      for (const code of codes) {
        const ev = evaluateStock(code, i, p);
        if (ev !== null) evaluated.push(ev);
      }
      const selected = evaluated.filter(ev => ev.eligible);
      const rejectsFull = evaluated.filter(ev => !ev.eligible);
      const rejects = rejectsFull.slice().sort((a, b) => {
        if (a.fail_count !== b.fail_count) return a.fail_count - b.fail_count;
        const ra = a.metrics.r30, rb = b.metrics.r30;
        const na = (ra === null || ra === undefined), nb = (rb === null || rb === undefined);
        if (na !== nb) return na ? 1 : -1;
        if (!na && ra !== rb) return ra - rb;
        return a.code < b.code ? -1 : (a.code > b.code ? 1 : 0);
      });
      const stages = [{ key: "limit", label: "收盘涨停（核心口径）", count: evaluated.length, dropped: 0, passed: evaluated.length }];
      let alive = evaluated.slice();
      const seqLabels = { price: "价格区间", first_board: "N日首板", range: "振幅比", turnover: "平均换手", gap: "无向上跳空", data: "数据完整" };
      for (const stageKey of ORDER) {
        const remain = alive.filter(ev => !!ev.checks[stageKey]);
        const dropped = alive.length - remain.length;
        stages.push({
          key: stageKey, label: seqLabels[stageKey], count: remain.length, dropped,
          passed: remain.length, rule: webConditionLabel(stageKey, p),
        });
        alive = remain;
      }
      const rejectCounter = {};
      for (const k of ORDER) rejectCounter[k] = 0;
      for (const ev of rejectsFull) {
        if (ev.evaluation_error) continue;
        for (const k of ORDER) if (!ev.checks[k]) rejectCounter[k] += 1;
      }
      const failLabels = { price: "价格不在区间", first_board: "非首板/未收盘涨停", range: "振幅比超阈值", turnover: "换手率不在区间", gap: "向上跳空未回补", data: "存在数据异常" };
      const rejectCounts = [];
      for (const k of ORDER) {
        if (rejectCounter[k] > 0) rejectCounts.push({ key: k, label: failLabels[k] || k, count: rejectCounter[k], rule: webConditionLabel(k, p) });
      }
      rejectCounts.sort((a, b) => b.count - a.count);
      const topReasons = rejectCounts.slice(0, 4);
      const totalHit = evaluated.length;
      const sealedCount = evaluated.filter(ev => ev.sealed_limit_up === 1).length;
      const closedCount = evaluated.filter(ev => ev.closed_at_limit === 1).length;
      let historyNote;
      if (!historyReady) {
        historyNote = `该日期在窗口内仅位于第 ${i} 个交易日，早于完成 ${need} 日历史条件所需的最早日期 ${minReadyDate || "—"}，30 日振幅/换手/首板条件无法完整计算，筛选结果仅作提示。`;
      } else {
        historyNote = `核心口径：收盘涨停 hit_limit_up（官方涨停池仅验证封板状态）。前置窗口：近 ${fr} 日前复权振幅、近 ${fr} 日平均换手、近 ${fb} 个交易日首板；数据条件仅检查信号日及之前 ${need} 个交易日。当前窗口最早可完整评估日期为 ${minReadyDate || "—"}。`;
      }
      const dayRaw = codes.map(c => R(STOCK_MAP.get(c), i)).filter(r => r !== null);
      const turns = [];
      let anyTurn = false;
      for (const r of dayRaw) {
        const t = sf(r[6]);
        if (t !== null) { turns.push(t); anyTurn = true; }
      }
      const evalErrors = evaluated.filter(ev => ev.evaluation_error);
      const result = {
        trade_date: tradeDate, date_index: i, params: p,
        summary: {
          total_limit_up: totalHit, hit_limit_up_count: totalHit,
          sealed_limit_count: sealedCount, closed_at_limit_count: closedCount,
          selected_count: selected.length, rejected_count: rejectsFull.length,
          reject_rate: totalHit ? rnd(rejectsFull.length / totalHit * 100.0, 1) : 0.0,
          avg_turnover_day: (dayRaw.length && anyTurn) ? rnd(turns.reduce((a, b) => a + b, 0) / dayRaw.length, 2) : null,
          universe_count: P.universe_count,
          evaluation_error_count: evalErrors.length,
          evaluation_errors: evalErrors.map(ev => ({ code: ev.code, name: ev.name, error: ev.evaluation_error })),
        },
        stages, reject_counts: rejectCounts, top_reasons: topReasons,
        selected, rejects, history_ready: historyReady, history_note: historyNote, min_ready_date: minReadyDate,
      };
      cachePut(screenCache, ck, result);
      return result;
    }

    function _histogram(values) {
      const edges = [[-1e9, -20.0, "≤-20%"], [-20.0, -15.0, "-20~-15%"], [-15.0, -10.0, "-15~-10%"],
        [-10.0, -5.0, "-10~-5%"], [-5.0, 0.0, "-5~0%"], [0.0, 5.0, "0~5%"],
        [5.0, 10.0, "5~10%"], [10.0, 15.0, "10~15%"], [15.0, 20.0, "15~20%"], [20.0, 1e9, "≥20%"]];
      return edges.map(([lo, hi, label]) => {
        let cnt = 0;
        if (lo <= -1e8) cnt = values.filter(v => v < hi).length;
        else if (hi >= 1e8) cnt = values.filter(v => v >= lo).length;
        else cnt = values.filter(v => v >= lo && v < hi).length;
        return { label, count: cnt };
      });
    }
    function aggStats(values) {
      const vals = values.filter(v => v !== null && v !== undefined).map(Number).filter(Number.isFinite).sort((a, b) => a - b);
      const n = vals.length;
      if (!n) return { n: 0, avg: null, median: null, win_rate: null, best: null, worst: null, p25: null, p75: null };
      function pct(idx) {
        const pos = (n - 1) * idx;
        const lo = Math.floor(pos), hi = Math.min(n - 1, lo + 1);
        return vals[lo] + (vals[hi] - vals[lo]) * (pos - lo);
      }
      return {
        n,
        avg: rnd(vals.reduce((a, b) => a + b, 0) / n, 2),
        median: rnd(pct(0.5), 2),
        win_rate: rnd(vals.filter(v => v > 0).length / n * 100.0, 1),
        best: rnd(vals[n - 1], 2),
        worst: rnd(vals[0], 2),
        p25: rnd(pct(0.25), 2),
        p75: rnd(pct(0.75), 2),
      };
    }
    function summarizeForward(signals) {
      const a_stats = {}, a_status_counts = {};
      for (const h of FWD_H) {
        const key = "r" + h;
        const sk = String(h);
        const completeVals = signals.filter(s => s.a_status && s.a_status[sk] === "complete").map(s => s[key]);
        const counts = {};
        for (const s of signals) {
          const st = (s.a_status && s.a_status[sk] !== undefined) ? s.a_status[sk] : "missing";
          counts[st] = (counts[st] || 0) + 1;
        }
        a_status_counts[sk] = counts;
        const stat = aggStats(completeVals);
        stat.status_counts = counts;
        let excluded = 0;
        for (const k of Object.keys(counts)) if (k !== "complete") excluded += counts[k];
        stat.excluded_incomplete = excluded;
        a_stats[key] = stat;
      }
      const maxComplete = signals.filter(s => s.max_gain_observation_complete);
      const obsCounts = {};
      for (const s of signals) {
        const st = s.observation_status || "missing";
        obsCounts[st] = (obsCounts[st] || 0) + 1;
      }
      a_stats.max_gain = aggStats(maxComplete.map(s => s.max_gain));
      a_stats.max_drawdown = aggStats(maxComplete.map(s => s.max_drawdown));
      a_stats.max_gain.observation_status_counts = obsCounts;
      a_stats.max_gain.incomplete_excluded = signals.length - maxComplete.length;
      a_stats.max_drawdown.observation_status_counts = obsCounts;
      a_stats.max_drawdown.incomplete_excluded = signals.length - maxComplete.length;
      const subComplete = signals.filter(s => s.subsequent_limit_ups_complete);
      a_stats.subsequent_limit_ups = aggStats(subComplete.map(s => Number(s.subsequent_limit_ups)));
      a_stats.subsequent_limit_ups.observation_status_counts = obsCounts;
      a_stats.subsequent_limit_ups.incomplete_excluded = signals.length - subComplete.length;
      const b_stats = {}, b_status_counts = {};
      for (const h of B_H) {
        const key = "b" + h, sk = String(h);
        const completeVals = signals.filter(s => s.b_status && s.b_status[sk] === "complete").map(s => s[key]);
        const counts = {};
        for (const s of signals) {
          const st = (s.b_status && s.b_status[sk] !== undefined) ? s.b_status[sk] : "missing";
          counts[st] = (counts[st] || 0) + 1;
        }
        b_status_counts[sk] = counts;
        const stat = aggStats(completeVals);
        stat.status_counts = counts;
        let excluded = 0;
        for (const k of Object.keys(counts)) if (k !== "complete") excluded += counts[k];
        stat.excluded_incomplete = excluded;
        b_stats[key] = stat;
      }
      const entry_counts = {};
      for (const s of signals) {
        const st = s.entry_status || "unknown";
        entry_counts[st] = (entry_counts[st] || 0) + 1;
      }
      const reason_map = {
        one_word_limit: "一字涨停", suspended: "次日停牌", missing_bar: "次日行情缺失",
        window_insufficient: "窗口最后一日/窗口不足", limit_status_unknown: "次日涨停状态未知",
        error: "单股数据异常",
      };
      const blocked = {};
      for (const s of signals) {
        const st = s.entry_status || "unknown";
        if (st !== "tradable") {
          const label = reason_map[st] || st;
          blocked[label] = (blocked[label] || 0) + 1;
        }
      }
      return {
        a_stats, b_stats, a_status_counts, b_status_counts,
        entry_status_counts: entry_counts, tradable_count: entry_counts.tradable || 0, blocked,
      };
    }
    function history(params) {
      const p = normalizeParams(params);
      const ck = "history|" + paramsKey(p);
      const cached = cacheGet(historyCache, ck);
      if (cached) return cached;
      const fr = Math.trunc(p.friction_days), fb = Math.trunc(p.first_board_days);
      const start_i = Math.max(fr, fb);
      const signals = [], daily = [];
      const signalDates = new Set();
      const eligibleDates = start_i < D ? D - start_i : 0;
      for (let i = 0; i < D; i++) {
        const d = DATES[i];
        const hitCodes = (hitByDate.get(d) || []).filter(c => inUniverse(c, i));
        const sealedCount = (sealedByDate.get(d) || []).filter(c => inUniverse(c, i)).length;
        let sigCount = 0;
        if (i >= start_i) {
          for (const code of hitCodes) {
            const ev = evaluateStock(code, i, p);
            if (!ev || !ev.eligible) continue;
            sigCount += 1;
            signalDates.add(i);
            const fw = forwardSafe(code, i);
            const m = ev.metrics;
            signals.push(Object.assign({
              code, name: ev.name, trade_date: d, date_index: i,
              close: m.close, pct_change: m.pct_change, r30: m.r30,
              avg_turnover: m.avg_turnover, turnover_today: m.turnover_today,
              amount: m.amount, limit_count: m.limit_count,
              hit_limit_up: ev.hit_limit_up, closed_at_limit: ev.closed_at_limit,
              sealed_limit_up: ev.sealed_limit_up,
              sealing_status: (ev.sealing || {}).sealing_status,
              lr_slope_30: m.lr_slope_30, lr_slope_30_pct: m.lr_slope_30_pct,
              close_std_30: m.close_std_30, close_std_30_pct: m.close_std_30_pct,
              vol_ratio_30: m.vol_ratio_30, amount_ratio_30: m.amount_ratio_30,
            }, fw));
          }
        }
        daily.push({ trade_date: d, limit_up_count: hitCodes.length, sealed_limit_up_count: sealedCount, signal_count: sigCount });
      }
      const fwSummary = summarizeForward(signals);
      const a_stats = fwSummary.a_stats, b_stats = fwSummary.b_stats;
      const histograms = {};
      for (const h of FWD_H) {
        const key = "r" + h, sk = String(h);
        histograms[key] = _histogram(signals.filter(s => s[key] !== null && s[key] !== undefined && s.a_status && s.a_status[sk] === "complete").map(s => s[key]));
      }
      const sigSorted = signals.slice().sort((a, b) => {
        if (a.trade_date !== b.trade_date) return a.trade_date < b.trade_date ? 1 : -1;
        if (a.code !== b.code) return a.code < b.code ? 1 : -1;
        return 0;
      });
      const result = {
        params: p, window_start: P.window_start, trade_date: P.trade_date,
        eligible_dates: eligibleDates, min_ready_date: start_i < D ? DATES[start_i] : null,
        signal_count: signals.length, signal_date_count: signalDates.size,
        tradable_count: fwSummary.tradable_count, blocked: fwSummary.blocked,
        entry_status_counts: fwSummary.entry_status_counts,
        a_status_counts: fwSummary.a_status_counts, b_status_counts: fwSummary.b_status_counts,
        forward_error_count: signals.filter(s => s.forward_error).length,
        evaluation_error_count: signals.filter(s => s.evaluation_error).length,
        a_stats, b_stats, daily, histograms, signals: sigSorted,
        overall: {
          avg_r30: aggStats(signals.map(s => s.r30)).avg,
          avg_turnover: aggStats(signals.map(s => s.avg_turnover)).avg,
          avg_close: aggStats(signals.map(s => s.close)).avg,
        },
        notes: [
          `当前数据窗口 ${P.window_start} ~ ${P.trade_date} 共 ${D} 个交易日，完成 ${fr} 日历史条件需前置 ${Math.max(fr, fb)} 日，可回放日期 ${eligibleDates} 天；样本量很小，仅用于理解规则与数据，不构成投资建议或回测结论。`,
          "核心涨停口径 hit_limit_up = 收盘价达到涨停价（closed_at_limit）；同花顺官方涨停池仅作为封板验证（sealed_limit_up）。",
          "A 口径：信号当日收盘价为基准，未来 1/5/10/20 个交易日收盘收益；仅完整周期（窗口足够且区间无停牌/缺失）计入对应统计。",
          "B 口径：次日未一字涨停、未停牌/缺失且有行情时，假设次日开盘价买入；持有 h 个交易日后按信号日 i+h 收盘卖出。",
          "最大浮盈/最大回撤为未来 20 个交易日观察，仅“观察完整”的样本进入完整统计；不完整样本保留数值并标记状态。",
          "历史评估按信号日及之前数据独立检查，未来日期的数据质量异常不会影响过去信号；历史入池使用 stock_status_history 当日状态。",
        ],
      };
      cachePut(historyCache, ck, result);
      return result;
    }

    function historyDate(tradeDate, params) {
      const p = normalizeParams(params);
      const sc = screen(tradeDate, p);
      const i = sc.date_index;
      const results = [];
      for (const ev of sc.selected.concat(sc.rejects)) {
        const item = Object.assign({}, ev);
        item.selected = !!ev.eligible;
        item.forward = forwardSafe(ev.code, i);
        results.push(item);
      }
      const selected = results.filter(r => r.selected);
      const forwardComp = {};
      for (const h of [5, 10, 20]) {
        const sk = String(h);
        const aCounts = {}, selACounts = {}, selBCounts = {};
        for (const r of results) {
          const st = (r.forward.a_status && r.forward.a_status[sk] !== undefined) ? r.forward.a_status[sk] : "missing";
          aCounts[st] = (aCounts[st] || 0) + 1;
        }
        for (const r of selected) {
          const sa = (r.forward.a_status && r.forward.a_status[sk] !== undefined) ? r.forward.a_status[sk] : "missing";
          selACounts[sa] = (selACounts[sa] || 0) + 1;
          const sb = (r.forward.b_status && r.forward.b_status[sk] !== undefined) ? r.forward.b_status[sk] : "missing";
          selBCounts[sb] = (selBCounts[sb] || 0) + 1;
        }
        forwardComp[sk] = {
          all_a_status_counts: aCounts, selected_a_status_counts: selACounts, selected_b_status_counts: selBCounts,
          selected_a_complete: selACounts.complete || 0,
          selected_b_complete: selBCounts.complete || 0,
          selected_total: selected.length,
        };
      }
      const dataComplete = {
        run_status: P.run.status, run_data_ready: !!P.run.data_ready,
        target_date_coverage: P.run.target_date_coverage,
        history_ready: !!sc.history_ready,
        candidate_count: results.length,
        asof_data_ok_count: results.filter(ev => ev.checks && ev.checks.data).length,
        evaluation_error_count: sc.summary.evaluation_error_count || 0,
        selected_count: selected.length,
        selected_asof_data_ok: selected.length ? selected.every(ev => ev.checks && ev.checks.data) : null,
        forward: forwardComp,
      };
      return {
        trade_date: tradeDate, date_index: i, params: p,
        history_ready: sc.history_ready, history_note: sc.history_note, min_ready_date: sc.min_ready_date,
        summary: sc.summary, reject_counts: sc.reject_counts, top_reasons: sc.top_reasons,
        selected, results, data_complete: dataComplete,
      };
    }

    // -------------------------------------------------------- overview
    function overview(params) {
      const p = normalizeParams(params || undefined);
      const target = screen(P.trade_date, p);
      const hist = history(p);
      const latestSignals = hist.signals.slice(0, 8);
      const s = target.summary;
      const level = s.selected_count > 0 ? "good" : "neutral";
      const insights = [];
      insights.push(
        `${P.trade_date} 核心口径收盘涨停 ${s.total_limit_up} 只（其中官方涨停池封板确认 ${s.sealed_limit_count} 只），` +
        (s.selected_count ? `按当前默认规则有 ${s.selected_count} 只进入异常涨停池。` :
          "在默认规则下没有个股同时满足全部条件——这属于严格筛选下的正常结果，可在「异常涨停池」页调整参数观察各条件如何逐步过滤。")
      );
      if (target.top_reasons.length) {
        insights.push("当日被筛除股票的主要未通过条件：" + target.top_reasons.map(r => `${r.label}（${r.count} 只）`).join("、") + "。");
      }
      const r5 = hist.a_stats.r5;
      if (r5.n) {
        insights.push(
          `在当前 ${P.window_start} ~ ${P.trade_date} 数据窗口内，规则共产生 ${hist.signal_count} 个历史信号（覆盖 ${hist.signal_date_count} 个交易日）；` +
          `A 口径完整样本持有 5 日平均收益 ${r5.avg}%、上涨占比 ${r5.win_rate}%（n=${r5.n}，仅完整周期样本），统计意义有限。`
        );
      }
      insights.push("数据正确性：首板遇到未知历史涨停状态会标记未知；前瞻收益 5/10/20 日分别验证数据完整性；历史 ST 未知不冒充；次日涨停状态未知不认定 B 口径可交易。");
      const q = P.quality || {};
      const warnings = (q.issue_groups || []).filter(g => g.severity === "warning").reduce((a, g) => a + g.count, 0);
      return {
        run: P.run, trade_date: P.trade_date, window_start: P.window_start,
        latest_update_at: P.latest_update_at, collection_status: P.collection_status,
        days: D, universe_count: P.universe_count, params: p,
        target: {
          date: P.trade_date,
          official_limit_count: s.sealed_limit_count,
          hit_limit_count: s.hit_limit_up_count,
          selected_count: s.selected_count,
          rejected_count: s.rejected_count,
          top_reasons: target.top_reasons,
          stages: target.stages,
          day_avg_turnover: s.avg_turnover_day,
          evaluation_error_count: s.evaluation_error_count || 0,
        },
        today_limit_up_count: s.hit_limit_up_count,
        today_selected_count: s.selected_count,
        today_selected: target.selected,
        latest_signals: latestSignals,
        history: {
          signal_count: hist.signal_count, signal_date_count: hist.signal_date_count,
          eligible_dates: hist.eligible_dates, tradable_count: hist.tradable_count,
          a_stats: hist.a_stats, b_stats: hist.b_stats,
        },
        daily: hist.daily,
        quality: { errors: q.error_stock_count || 0, warnings, issue_groups: q.issue_groups || [] },
        sources: { raw: (q.sources || {}).raw || {}, adjusted: (q.sources || {}).adjusted || {} },
        pool_verification: q.pool_verification,
        seal_stats: q.seal_stats,
        daily_auto: P.daily || null,
        insights, level,
      };
    }

    // -------------------------------------------------------- stock detail
    function maSeries(src, n) {
      const out = [];
      for (let i = 0; i < src.length; i++) {
        if (i < n - 1) { out.push(null); continue; }
        const win = src.slice(i - n + 1, i + 1);
        if (win.some(v => v === null || v === undefined)) out.push(null);
        else out.push(rnd(win.reduce((a, b) => a + b, 0) / n, 3));
      }
      return out;
    }
    function stockDetail(codeRaw, tradeDate, params) {
      const code = normalizeStockCode(codeRaw);
      if (!STOCK_MAP.has(code)) throw new Error(`未找到股票 ${code}（仅支持数据库内的沪深主板股票）`);
      const s = STOCK_MAP.get(code);
      const p = normalizeParams(params);
      let dateStr = tradeDate || P.trade_date;
      if (!DATE_IDX.has(dateStr)) dateStr = P.trade_date;
      const idx = DATE_IDX.get(dateStr);
      const raw_chart = [], qfq_chart = [], closes_raw = [], closes_qfq = [];
      const volume = [], amount = [], turnover = [], pct = [];
      const limit_flags = [], computed_flags = [], sealed_flags = [], sealing_statuses = [];
      const limit_prices = [], pending_flags = [];
      const limit_dates = [], sealed_limit_dates = [];
      for (let i = 0; i < D; i++) {
        const r = R(s, i), a = A(s, i), l = L(s, i);
        if (r) {
          const ro = sf(r[0]), rh = sf(r[1]), rl = sf(r[2]), rc = sf(r[3]);
          raw_chart.push((ro !== null && rh !== null && rl !== null && rc !== null) ? [ro, rc, rl, rh] : null);
          closes_raw.push(rc);
          volume.push(sf(r[4])); amount.push(sf(r[5])); turnover.push(sf(r[6])); pct.push(sf(r[7]));
          pending_flags.push(!!r[8]);
        } else {
          raw_chart.push(null); closes_raw.push(null); volume.push(null); amount.push(null);
          turnover.push(null); pct.push(null); pending_flags.push(false);
        }
        if (a) {
          const ao = sf(a[9]), ah = sf(a[10]), al = sf(a[11]), ac = sf(a[12]);
          qfq_chart.push((ao !== null && ah !== null && al !== null && ac !== null) ? [ao, ac, al, ah] : null);
          closes_qfq.push(ac);
        } else { qfq_chart.push(null); closes_qfq.push(null); }
        if (l) {
          const hit = l[13] === 1 ? 1 : 0;
          const closed = l[14] === 1 ? 1 : 0;
          const sealed = l[15];
          limit_flags.push(hit);
          computed_flags.push(closed);
          sealed_flags.push(sealed === 1 ? 1 : (sealed === 0 ? 0 : -1));
          limit_prices.push(l[17]);
          if (hit) limit_dates.push(DATES[i]);
          if (sealed === 1) sealed_limit_dates.push(DATES[i]);
        } else {
          limit_flags.push(0); computed_flags.push(0); sealed_flags.push(-1); limit_prices.push(null);
        }
        const rec = sealAt(code, i);
        sealing_statuses.push(rec ? rec.sealing_status : null);
      }
      const ev = evaluateStock(code, idx, p);
      const issues = (P.issues_by_code && P.issues_by_code[code]) ? P.issues_by_code[code] : [];
      const status_at = statusAt(s, idx);
      const stock_public = {
        code: s.c, name: s.n, exchange: s.e, board: s.bd, list_date: s.ld, industry: s.ind,
        current_in_universe: s.ciu, current_is_st: s.cis, name_at_date: status_at.name,
      };
      const fwd = forwardSafe(code, idx);
      const recent = [];
      for (let j = Math.max(0, idx - 29); j <= idx; j++) {
        const lj = L(s, j);
        if (!lj) continue;
        const hitJ = lj[13] === 1, closedJ = lj[14] === 1, sealedJ = lj[15] === 1;
        if (!(hitJ || closedJ || sealedJ)) continue;
        const rj = R(s, j);
        const sealJ = sealAt(code, j);
        recent.push({
          trade_date: DATES[j],
          close: (rj && sf(rj[3]) !== null) ? rnd(sf(rj[3]), 2) : null,
          pct_change: (rj && sf(rj[7]) !== null) ? rnd(sf(rj[7]), 2) : null,
          hit_limit_up: hitJ, closed_at_limit: closedJ, sealed_limit_up: lj[15],
          limit_up_price: lj[17],
          sealing_status: sealJ ? sealJ.sealing_status : null,
          open_num: sealJ ? sealJ.open_num : null,
          limit_up_type: sealJ ? sealJ.limit_up_type : null,
        });
      }
      recent.reverse();
      const lAt = L(s, idx);
      const at_date = {
        has_bar: !!R(s, idx),
        hit_limit_up: !!(lAt && lAt[13] === 1),
        closed_at_limit: !!(lAt && lAt[14] === 1),
        sealed_limit_up: lAt ? lAt[15] : null,
        is_limit_up: !!(lAt && lAt[13] === 1),
        legacy_is_limit_up: !!(lAt && lAt[19] === 1),
        computed_is_limit_up: !!(lAt && lAt[14] === 1),
        pool_verified: !!(lAt && (lAt[16] === 1 || lAt[16] === true)),
        limit_up_price: lAt ? lAt[17] : null,
        limit_pct: lAt ? lAt[18] : null,
        is_limit_up_source: lAt ? "close_at_limit_rule" : null,
        sealing: sealAt(code, idx),
      };
      return {
        stock: stock_public,
        trade_date: dateStr, date_index: idx, dates: DATES.slice(),
        chart: {
          raw: raw_chart, qfq: qfq_chart,
          ma5_raw: maSeries(closes_raw, 5), ma10_raw: maSeries(closes_raw, 10), ma20_raw: maSeries(closes_raw, 20),
          ma5_qfq: maSeries(closes_qfq, 5), ma10_qfq: maSeries(closes_qfq, 10), ma20_qfq: maSeries(closes_qfq, 20),
          volume, amount, turnover, pct,
          limit_flags, computed_flags, sealed_flags, sealing_status: sealing_statuses,
          limit_prices, pending_flags,
        },
        limit_dates, sealed_limit_dates: sealed_limit_dates,
        recent_limit_records: recent, recent_limit_record_count: recent.length,
        forward: fwd, issues, evaluation: ev,
        status_at_date: status_at, at_date, params: p,
      };
    }

    // -------------------------------------------------------- watchlist / settings
    function loadWatchEntries() {
      const raw = lsGet(LS_WATCH);
      if (!raw) return [];
      try {
        const arr = JSON.parse(raw);
        return Array.isArray(arr) ? arr.filter(x => x && x.stock_code) : [];
      } catch (e) { return []; }
    }
    function saveWatchEntries(arr) { lsSet(LS_WATCH, JSON.stringify(arr)); }
    function watchlistEnriched() {
      const idx = D - 1;
      const rows = loadWatchEntries().slice().sort((a, b) => {
        if (a.added_at !== b.added_at) return a.added_at < b.added_at ? 1 : -1;
        return a.stock_code < b.stock_code ? -1 : (a.stock_code > b.stock_code ? 1 : 0);
      });
      return rows.map(r => {
        const s = STOCK_MAP.get(r.stock_code);
        const item = {
          stock_code: r.stock_code, name: s ? s.n : r.stock_code, exchange: s ? s.e : null,
          added_at: r.added_at, note: r.note === undefined ? null : r.note,
        };
        if (s) {
          const raw = R(s, idx);
          if (raw) {
            item.close = sf(raw[3]) !== null ? rnd(sf(raw[3]), 2) : null;
            item.pct_change = sf(raw[7]) !== null ? rnd(sf(raw[7]), 2) : null;
            const l = L(s, idx);
            item.hit_limit_up = !!(l && l[13] === 1);
          }
        }
        return item;
      });
    }
    function addOrUpdateWatch(rawCode, note, isUpdate) {
      const code = normalizeStockCode(rawCode);
      if (!STOCK_MAP.has(code)) throw new Error(`股票代码 ${code} 不在股票基础表中，无法加入自选`);
      const arr = loadWatchEntries();
      let existing = arr.find(x => x.stock_code === code);
      let normalizedNote;
      if (note !== undefined && note !== null) normalizedNote = String(note).trim().slice(0, 500) || null;
      const out = { ok: true, item: null };
      if (!existing) {
        existing = { stock_code: code, added_at: nowIso(), note: (note !== undefined && note !== null) ? normalizedNote : null };
        arr.push(existing);
      } else if (note !== undefined && note !== null) {
        existing.note = normalizedNote;
      }
      saveWatchEntries(arr);
      out.item = { stock_code: existing.stock_code, added_at: existing.added_at, note: existing.note };
      if (!isUpdate) {
        const s = STOCK_MAP.get(code);
        out.item.name = s ? s.n : code;
        out.item.exchange = s ? s.e : null;
      }
      return out;
    }
    function removeWatch(rawCode) {
      const code = normalizeStockCode(rawCode);
      const arr = loadWatchEntries();
      const before = arr.length;
      const next = arr.filter(x => x.stock_code !== code);
      saveWatchEntries(next);
      return { ok: true, removed: next.length !== before };
    }

    function meta() {
      const eff = effectiveParams();
      const stockList = SORTED_CODES.map(c => ({ code: c, name: STOCK_MAP.get(c).n, exchange: STOCK_MAP.get(c).e }));
      return {
        app: P.app, version: P.version, phase: P.phase, run: P.run,
        dates: DATES.slice(), trade_date: P.trade_date, window_start: P.window_start,
        stock_count: P.stock_count, universe_count: P.universe_count, stocks: stockList,
        default_params: eff.params, param_limits: P.param_limits, condition_order: ORDER,
        metric_definitions: {
          hit_limit_up: "核心涨停口径：收盘价达到涨停价 closed_at_limit",
          closed_at_limit: "规则口径：收盘价达到按交易所规则及官方价格计算的涨停价",
          sealed_limit_up: "封板验证口径：同花顺官方涨停池是否收录（未校验日期为空）",
          research_indicators: "30日线性回归斜率/收盘价标准差/量比/额比，基于信号日前30个交易日，暂不参与硬性筛选",
        },
        builtin_default_params: normalizeParams(DEFAULTS),
        saved_default_params: eff.saved,
        params_source: eff.source,
        standalone: true,
      };
    }
    function settingsPayload() {
      const eff = effectiveParams();
      const q = P.quality || {};
      const idleTask = {
        task_id: null, status: "idle", stage: "idle", message: "单文件 HTML 模式：数据已内置",
        progress: 0, processed: 0, total: 0, started_at: null, finished_at: null,
        trade_date: P.trade_date, run_id: P.run.run_id, error: null, result_status: null,
        data_ready: null, reloaded: false,
      };
      return {
        builtin_default_params: normalizeParams(DEFAULTS), saved_default_params: eff.saved,
        effective_default_params: eff.params, params_source: eff.source,
        run: P.run, latest_update_at: P.latest_update_at, collection_status: P.collection_status,
        failures: P.failures || [], failure_count: P.failure_count || 0,
        quality_summary: {
          error_stock_count: q.error_stock_count || 0,
          affected_stock_count: q.affected_stock_count || 0,
          issue_groups: q.issue_groups || [], checks: q.checks || [],
        },
        watchlist_count: loadWatchEntries().length,
        daily: P.daily || null,
        update_task: idleTask,
        db_path: "单文件 HTML 内置数据（SQLite 快照）",
        data_dir: "单文件 HTML（无需启动本地网站）",
        schema_version: P.schema, expected_schema_version: P.schema,
        standalone: true, built_at: P.generated_at,
      };
    }

    // -------------------------------------------------------- CSV exports
    function conditionStatusMap(ev) {
      const out = {};
      for (const c of (ev.conditions || [])) out[c.key] = c.unknown ? "未知" : (c.passed ? "通过" : "未通过");
      return out;
    }
    function firstBoardText(ev) {
      const c = (ev.conditions || []).find(x => x.key === "first_board");
      if (!c) return "";
      if (c.unknown) return "未知";
      return c.passed ? "是" : "否";
    }
    function exportPoolCsv(tradeDate, params, scope) {
      const p = normalizeParams(params);
      const sc = screen(tradeDate, p);
      const evs = scope === "selected" ? sc.selected : sc.selected.concat(sc.rejects);
      const rows = [[
        "交易日", "股票代码", "股票名称", "收盘价", "涨跌幅(%)", "30日振幅比", "平均换手率(%)",
        "首板判断", "涨停日期", "入选", "未通过项数",
        "价格条件", "首板条件", "振幅比条件", "换手率条件", "跳空条件", "数据条件",
        "规则触板closed", "官方封板sealed", "核心涨停hit",
        "30日回归斜率(%/日)", "30日收盘标准差(%)", "量比30", "额比30",
      ]];
      for (const ev of evs) {
        const m = ev.metrics || {};
        const cs = conditionStatusMap(ev);
        rows.push([
          ev.trade_date, ev.code, ev.name, m.close, m.pct_change, m.r30, m.avg_turnover,
          firstBoardText(ev), ev.trade_date, ev.eligible ? "是" : "否", ev.fail_count,
          cs.price || "", cs.first_board || "", cs.range || "", cs.turnover || "", cs.gap || "", cs.data || "",
          ev.closed_at_limit, ev.sealed_limit_up, ev.hit_limit_up ? 1 : 0,
          m.lr_slope_30_pct, m.close_std_30_pct, m.vol_ratio_30, m.amount_ratio_30,
        ]);
      }
      return csvText(rows);
    }
    function historyRow(s, selected) {
      const row = [];
      if (selected !== undefined && selected !== null) row.push(selected ? "是" : "否");
      row.push(
        s.trade_date, s.code, s.name, s.close, s.pct_change, s.r30, s.avg_turnover, s.limit_count,
        s.hit_limit_up, s.sealed_limit_up, s.sealing_status,
        s.lr_slope_30_pct, s.close_std_30_pct, s.vol_ratio_30, s.amount_ratio_30,
        s.r5, s.r10, s.r20,
        (s.a_status || {})["5"], (s.a_status || {})["10"], (s.a_status || {})["20"],
        s.b5, s.b10, s.b20,
        (s.b_status || {})["5"], (s.b_status || {})["10"], (s.b_status || {})["20"],
        s.entry_status, s.entry_note,
        s.max_gain, s.max_gain_observation_complete,
        s.max_drawdown, s.max_drawdown_observation_complete,
        s.subsequent_limit_ups, s.subsequent_limit_ups_complete,
        s.forward_error || ""
      );
      return row;
    }
    function exportHistoryCsv(params) {
      const p = normalizeParams(params);
      const hi = history(p);
      const rows = [[
        "信号日", "股票代码", "股票名称", "收盘价", "涨跌幅(%)", "30日振幅比", "平均换手率(%)", "近30日涨停次数",
        "核心涨停hit", "官方封板sealed", "封板状态",
        "30日回归斜率(%/日)", "30日收盘标准差(%)", "量比30", "额比30",
        "A_5日(%)", "A_10日(%)", "A_20日(%)", "A_5日状态", "A_10日状态", "A_20日状态",
        "B_5日(%)", "B_10日(%)", "B_20日(%)", "B_5日状态", "B_10日状态", "B_20日状态",
        "B次日买入状态", "B次日买入说明",
        "最大浮盈(%)", "最大浮盈观察完整", "最大浮亏(%)", "最大浮亏观察完整",
        "后续涨停次数", "后续涨停观察完整", "前瞻收益异常",
      ]];
      for (const s of hi.signals) rows.push(historyRow(s));
      return csvText(rows);
    }
    function exportHistoryDateCsv(tradeDate, params, scope) {
      const p = normalizeParams(params);
      const hd = historyDate(tradeDate, p);
      const items = scope === "selected" ? hd.selected : hd.results;
      const rows = [[
        "入选", "交易日", "股票代码", "股票名称", "收盘价", "涨跌幅(%)", "30日振幅比", "平均换手率(%)", "近30日涨停次数",
        "核心涨停hit", "官方封板sealed", "封板状态",
        "30日回归斜率(%/日)", "30日收盘标准差(%)", "量比30", "额比30",
        "A_5日(%)", "A_10日(%)", "A_20日(%)", "A_5日状态", "A_10日状态", "A_20日状态",
        "B_5日(%)", "B_10日(%)", "B_20日(%)", "B_5日状态", "B_10日状态", "B_20日状态",
        "B次日买入状态", "B次日买入说明",
        "最大浮盈(%)", "最大浮盈观察完整", "最大浮亏(%)", "最大浮亏观察完整",
        "后续涨停次数", "后续涨停观察完整", "前瞻收益异常",
        "价格条件", "首板条件", "振幅比条件", "换手率条件", "跳空条件", "数据条件",
      ]];
      for (const ev of items) {
        const m = ev.metrics || {};
        const fw = ev.forward || {};
        const merged = Object.assign({
          trade_date: ev.trade_date, code: ev.code, name: ev.name,
          close: m.close, pct_change: m.pct_change, r30: m.r30, avg_turnover: m.avg_turnover,
          limit_count: m.limit_count, hit_limit_up: ev.hit_limit_up, sealed_limit_up: ev.sealed_limit_up,
          sealing_status: (ev.sealing || {}).sealing_status,
          lr_slope_30_pct: m.lr_slope_30_pct, close_std_30_pct: m.close_std_30_pct,
          vol_ratio_30: m.vol_ratio_30, amount_ratio_30: m.amount_ratio_30,
        }, fw);
        const cs = conditionStatusMap(ev);
        const row = historyRow(merged, !!ev.selected);
        row.push(cs.price || "", cs.first_board || "", cs.range || "", cs.turnover || "", cs.gap || "", cs.data || "");
        rows.push(row);
      }
      return csvText(rows);
    }

    // -------------------------------------------------------- request routing
    function qParams(searchParams) {
      const base = effectiveParams().params;
      const raw = Object.assign({}, base);
      for (const k of Object.keys(DEFAULTS)) {
        if (searchParams.has(k)) raw[k] = searchParams.get(k);
      }
      return normalizeParams(raw);
    }
    function qScreenParams(searchParams) {
      const raw = {};
      // 与 server._screen_params 一致：缺省使用当前生效默认参数，查询参数覆盖
      const base = effectiveParams().params;
      Object.assign(raw, base);
      for (const k of Object.keys(DEFAULTS)) {
        if (searchParams.has(k)) raw[k] = searchParams.get(k);
      }
      return normalizeParams(raw);
    }

    async function handle(method, path, searchParams, body) {
      if (method === "GET") {
        if (path === "/api/health") {
          return { json: { ok: true, trade_date: P.trade_date, version: P.version, update_running: false, standalone: true } };
        }
        if (path === "/api/meta") return { json: meta() };
        if (path === "/api/overview") return { json: overview(effectiveParams().params) };
        if (path === "/api/screen") {
          const date = searchParams.get("date") || P.trade_date;
          return { json: screen(date, qScreenParams(searchParams)) };
        }
        if (path === "/api/history") return { json: history(qScreenParams(searchParams)) };
        if (path === "/api/history/date") {
          const date = searchParams.get("date") || P.trade_date;
          return { json: historyDate(date, qScreenParams(searchParams)) };
        }
        if (path === "/api/quality") return { json: P.quality };
        if (path === "/api/hot_money") return { json: P.hot_money || { summary: {}, episodes: [], charts: {}, empty: true } };
        if (path === "/api/hot_model") return { json: P.hot_model || { empty: true, meta: {}, dates: [], runs: [], picks_by_date: {}, total_picks: 0, total_days: 0 } };
        if (path === "/api/hot_behavior") return { json: P.hot_behavior || { empty: true, meta: {}, dates: [], runs: [], signals_by_date: {}, total_signals: 0, total_days: 0, performance: {}, market_history: [] } };
        if (path === "/api/bottom") return { json: P.bottom || { empty: true, meta: {}, dates: [], runs: [], candidates_by_date: {}, total_candidates: 0, total_days: 0, performance: {} } };
        if (path === "/api/first_board") return { json: P.first_board || { empty: true, meta: {}, dates: [], runs: [], candidates_by_date: {}, total_candidates: 0, total_days: 0, performance: {} } };
        if (path.startsWith("/api/stock/")) {
          const code = decodeURIComponent(path.slice("/api/stock/".length)).replace(/\/+$/, "");
          if (!/^\d{6}$/.test(code)) return { status: 400, json: { error: `股票代码格式错误：${code}` } };
          const date = searchParams.get("date") || null;
          return { json: stockDetail(code, date, qScreenParams(searchParams)) };
        }
        if (path === "/api/watchlist") {
          const items = watchlistEnriched();
          return { json: { items, count: items.length } };
        }
        if (path === "/api/settings") return { json: settingsPayload() };
        if (path === "/api/update/status") return { json: settingsPayload().update_task };
        if (path === "/api/export/pool.csv") {
          const date = searchParams.get("date") || P.trade_date;
          const scope = searchParams.get("scope") || "all";
          if (["all", "selected"].indexOf(scope) < 0) throw new Error("scope 只能是 all 或 selected");
          const p = qScreenParams(searchParams);
          return { csv: exportPoolCsv(date, p, scope), filename: `pool_${date}.csv` };
        }
        if (path === "/api/export/history.csv") {
          const p = qScreenParams(searchParams);
          const date = searchParams.get("date");
          if (date) {
            const scope = searchParams.get("scope") || "all";
            if (["all", "selected"].indexOf(scope) < 0) throw new Error("scope 只能是 all 或 selected");
            return { csv: exportHistoryDateCsv(date, p, scope), filename: `history_${date}.csv` };
          }
          return { csv: exportHistoryCsv(p), filename: "history_signals.csv" };
        }
        return { status: 404, json: { error: `接口不存在：${path}` } };
      }
      // writes
      if (path === "/api/watchlist" && method === "POST") {
        const b = body || {};
        const code = String(b.code || b.stock_code || "").trim();
        if (!code) throw new Error("缺少股票代码 code");
        return { json: addOrUpdateWatch(code, b.note === undefined ? undefined : b.note, false) };
      }
      if (path.startsWith("/api/watchlist/") && (method === "PUT" || method === "DELETE")) {
        const code = decodeURIComponent(path.slice("/api/watchlist/".length)).replace(/\/+$/, "");
        if (!/^\d{6}$/.test(code)) throw new Error(`股票代码格式错误：${code}`);
        if (method === "DELETE") return { json: removeWatch(code) };
        const b = body || {};
        return { json: addOrUpdateWatch(code, b.note === undefined ? "" : b.note, true) };
      }
      if (path === "/api/settings/params" && method === "POST") {
        const b = body || {};
        const raw = (b.params && typeof b.params === "object" && !Array.isArray(b.params)) ? b.params : b;
        const saved = normalizeParams(raw);
        lsSet(LS_PARAMS, JSON.stringify(saved));
        return { json: { ok: true, saved_default_params: saved, effective_default_params: saved, params_source: "saved" } };
      }
      if (path === "/api/settings/reset-params" && method === "POST") {
        lsRemove(LS_PARAMS);
        const builtin = normalizeParams(DEFAULTS);
        return { json: { ok: true, saved_default_params: null, effective_default_params: builtin, params_source: "builtin" } };
      }
      if (path === "/api/update" && method === "POST") {
        return { status: 400, json: { error: "单文件 HTML 离线模式无法直接执行采集：请双击项目目录中的「更新数据.bat」（自动采集并重新生成 HTML），或运行 python main.py collect 后执行 python main.py build-html。" } };
      }
      return { status: 404, json: { error: `接口不存在：${method} ${path}` } };
    }

    return {
      handle, meta, overview, screen, history, historyDate, stockDetail, settingsPayload,
      exportPoolCsv, exportHistoryCsv, exportHistoryDateCsv, evaluateStock, computeForward,
      watchlistEnriched, addOrUpdateWatch, removeWatch, normalizeParams, effectiveParams, statusAt,
      _debug: { D, stocks: STOCKS.length, hitByDateSize: hitByDate.size },
    };
  }

  // ------------------------------------------------------------ install fetch interceptor
  const originalFetch = (typeof window.fetch === "function") ? window.fetch.bind(window) : null;
  const ready = (async () => {
    const payload = await readEmbeddedPayload();
    const engine = createEngine(payload);
    window.__ASTOCK_ENGINE__ = engine;
    return { payload, engine };
  })();
  window.ASTOCK_ENGINE_READY = ready;

  function jsonResp(obj, status) {
    return new Response(JSON.stringify(obj), {
      status: status || 200,
      headers: { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" },
    });
  }

  window.fetch = async function (input, init) {
    let urlStr;
    if (typeof input === "string") urlStr = input;
    else if (input && input.url) urlStr = input.url;
    else urlStr = String(input);
    let full;
    try { full = new URL(urlStr, window.location.href); } catch (e) { full = null; }
    let path = full ? full.pathname : urlStr;
    // file:///C:/api/meta 形式的 URL 路径会带盘符前缀，统一还原为 /api/...
    const apiPos = path.indexOf("/api/");
    if (apiPos > 0) path = path.slice(apiPos);
    const isApi = path.indexOf("/api/") === 0;
    if (!isApi) {
      if (originalFetch) return originalFetch(input, init);
      throw new Error("fetch unavailable");
    }
    let ctx;
    try {
      ctx = await ready;
    } catch (e) {
      return jsonResp({ error: "单文件数据加载失败：" + (e && e.message ? e.message : String(e)) }, 500);
    }
    try {
      const method = ((init && init.method) || (input && input.method) || "GET").toUpperCase();
      let body = null;
      const rawBody = init ? init.body : (input && input.body);
      if (rawBody !== undefined && rawBody !== null) {
        let rawText;
        if (typeof rawBody === "string") rawText = rawBody;
        else if (rawBody instanceof ArrayBuffer) rawText = new TextDecoder().decode(rawBody);
        else rawText = String(rawBody);
        if (rawText.trim()) {
          try { body = JSON.parse(rawText); }
          catch (e) { return jsonResp({ error: "请求体不是有效的 JSON" }, 400); }
        }
      }
      const res = await ctx.engine.handle(method, path, full ? full.searchParams : new URLSearchParams(), body);
      if (res && res.csv !== undefined) {
        const headers = { "Content-Type": "text/csv; charset=utf-8", "Cache-Control": "no-store" };
        if (res.filename) headers["Content-Disposition"] = `attachment; filename="${res.filename}"`;
        return new Response(res.csv, { status: res.status || 200, headers });
      }
      return jsonResp(res.json, res.status || 200);
    } catch (e) {
      return jsonResp({ error: (e && e.message) ? e.message : String(e) }, 400);
    }
  };
})();
