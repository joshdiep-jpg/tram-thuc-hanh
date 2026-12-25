// Lõi dùng chung cho 4 màn hình của bản trình diễn lấy số thứ tự.
// Mỗi số thứ tự là một bản ghi. Các máy đồng bộ qua máy chủ MQTT công cộng (chỉ dành cho demo, dữ liệu giả).
// Khi làm thật: thay phần "Đồng bộ" bằng máy chủ nội bộ của đơn vị, các màn hình giữ nguyên.

const DICH_VU = {
  A: { ten: 'Khám bệnh có bảo hiểm y tế', mota: 'Đăng ký khám, hưởng quyền lợi BHYT', giayto: 'Căn cước công dân, mã định danh hoặc thẻ BHYT' },
  B: { ten: 'Khám bệnh không dùng bảo hiểm', mota: 'Đăng ký khám dịch vụ', giayto: 'Căn cước công dân' },
  C: { ten: 'Khám bệnh theo bảo hiểm PVI', mota: 'Làm thủ tục khám và hồ sơ PVI', giayto: 'Căn cước công dân và thẻ bảo hiểm PVI' },
  D: { ten: 'Khám sức khỏe', mota: 'Đăng ký khám sức khỏe', giayto: 'Căn cước công dân' },
  E: { ten: 'Thanh toán viện phí', mota: 'Nộp tiền, nhận hóa đơn', giayto: 'Phiếu chỉ định hoặc phiếu thu' },
  F: { ten: 'Cán bộ Vietsovpetro', mota: 'Đăng ký khám cho cán bộ, nhân viên', giayto: 'Căn cước công dân và thẻ nhân viên' },
  G: { ten: 'Nhận kết quả, giấy tờ', mota: 'Kết quả xét nghiệm, bản sao hồ sơ', giayto: 'Căn cước công dân và phiếu hẹn' },
  H: { ten: 'Hướng dẫn, giải đáp', mota: 'Khi chưa rõ mình cần đến quầy nào', giayto: 'Không cần chuẩn bị giấy tờ' },
};
const UU_TIEN = ['Trẻ em dưới 6 tuổi', 'Người từ đủ 75 tuổi trở lên', 'Phụ nữ có thai', 'Người khuyết tật nặng hoặc đặc biệt nặng', 'Người có công với cách mạng'];
// gd = giả định, chưa đọc được bảng tên trong ảnh chụp thực tế
const QUAY_GOC = {
  1: { ten: 'Hướng dẫn', dv: ['H'], gd: 1 }, 2: { ten: 'Nhận kết quả', dv: ['G'], gd: 1 },
  3: { ten: 'Khám sức khỏe', dv: ['D'] }, 4: { ten: 'Cán bộ Vietsovpetro', dv: ['F'], gd: 1 },
  5: { ten: 'Thu ngân', dv: ['E'] }, 6: { ten: 'Thu ngân', dv: ['E'] },
  7: { ten: 'Khám không bảo hiểm', dv: ['B'] }, 8: { ten: 'Khám có BHYT', dv: ['A'] }, 9: { ten: 'Thủ tục PVI', dv: ['C'] },
};
const PHUT_MOI_LUOT = 4;
const SO_QUAY = [1, 2, 3, 4, 5, 6, 7, 8, 9];

const $ = s => document.querySelector(s);
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const maSo = t => t.dv + String(t.so).padStart(3, '0');
const tenChe = ten => { const p = String(ten).trim().split(/\s+/); return p.length < 2 ? p[0] : p[0] + ' ' + p.slice(1, -1).map(x => x[0] + '.').join(' ') + (p.length > 2 ? ' ' : '') + p.at(-1); };

/* ---------- Đồng bộ ---------- */
const ngay = new Date().toLocaleDateString('en-CA', { timeZone: 'Asia/Ho_Chi_Minh' }).replaceAll('-', '');
const thuMay = ['localhost', '127.0.0.1'].includes(location.hostname);
const GOC = `lay-so-demo-q9v4/${ngay}/`;
const MAY_CHU = thuMay ? ['ws://localhost:1884'] : ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
const KHO = new Map();
const nghe = [];
const ketNoi = { noi: 0, sanSang: false };
const kenh = 'BroadcastChannel' in self ? new BroadcastChannel(GOC) : null;
const khach = [];
const LA_NHAN_VIEN = /(dieu-phoi|quay|bang)/.test(location.pathname.split('/').pop());
const cuaMay = new Set();

const hopLe = r => {
  if (!r || typeof r !== 'object' || typeof r.id !== 'string' || !/^[a-z0-9-]{2,24}$/.test(r.id) || !Number.isInteger(r.v) || !Number.isFinite(r.ts)) return false;
  if (r.id === 'ky') return Number.isInteger(r.ky);
  if (r.id === 'quay') return SO_QUAY.every(n => r.ds?.[n] && Array.isArray(r.ds[n].dv) && r.ds[n].dv.every(d => DICH_VU[d]) && typeof r.ds[n].ten === 'string');
  return !!DICH_VU[r.dv] && Number.isInteger(r.so) && Number.isInteger(r.q) && r.q >= 0 && r.q <= 9 && Number.isInteger(r.ky)
    && ['cho', 'goi', 'xong', 'vang', 'huy'].includes(r.st) && Number.isFinite(r.seq) && typeof r.ten === 'string' && r.ten.length <= 60;
};
let hen = 0;
const baoDoi = () => { if (!hen) hen = setTimeout(() => { hen = 0; nghe.forEach(f => f()); }, 30); };
const luuMay = () => { try { localStorage.setItem(GOC, JSON.stringify([...KHO.values()])); } catch {} };
function nhan(r) {
  if (!hopLe(r)) return false;
  const cu = KHO.get(r.id);
  if (cu && (cu.v > r.v || (cu.v === r.v && cu.ts >= r.ts))) return false;
  KHO.set(r.id, r); luuMay(); baoDoi(); return true;
}
const phat = (c, r) => c.publish(GOC + r.id, JSON.stringify(r), { retain: true, qos: 1, ...(thuMay ? {} : { properties: { messageExpiryInterval: 43200 } }) });
function ghi(r) {
  const moi = { ...r, v: (KHO.get(r.id)?.v || 0) + 1, ts: Date.now() };
  if (!nhan(moi)) return;
  cuaMay.add(r.id);
  kenh?.postMessage(moi);
  khach.forEach(c => c.connected && phat(c, moi));
}
const MAY = Math.random().toString(36).slice(2);
function moKetNoi() {
  try { JSON.parse(localStorage.getItem(GOC) || '[]').forEach(nhan); } catch {}
  if (kenh) kenh.onmessage = e => nhan(e.data);
  for (const u of MAY_CHU) {
    const c = mqtt.connect(u, { protocolVersion: thuMay ? 4 : 5, reconnectPeriod: 3000, connectTimeout: 8000, keepalive: 30 });
    khach.push(c);
    const dem = () => { ketNoi.noi = khach.filter(x => x.connected).length; baoDoi(); };
    const xong = () => { if (!ketNoi.sanSang) { ketNoi.sanSang = true; baoDoi(); } };
    c.on('connect', () => c.subscribe(GOC + '+', { qos: 1 }, loi => {
      dem();
      if (loi) return;
      // Hỏi các máy đang mở để lấy hàng chờ hiện tại (có máy chủ công cộng không lưu lại dữ liệu cũ).
      const da = c._da = new Map();
      c.publish(GOC + 'hoi', MAY, { qos: 1 });
      setTimeout(() => {
        KHO.forEach(r => { if (c.connected && (LA_NHAN_VIEN || cuaMay.has(r.id)) && !((da.get(r.id) || 0) >= r.v)) phat(c, r); });
        if (da.size) xong();
      }, 1500);
      setTimeout(xong, 5000);
    }));
    c.on('close', dem);
    c.on('error', () => {});
    c.on('message', (tp, m) => {
      const muc = tp.slice(GOC.length), chu = m.toString();
      if (muc === 'hoi') { if (LA_NHAN_VIEN && chu !== MAY) c.publish(GOC + 'tra', JSON.stringify([...KHO.values()]), { qos: 1 }); return; }
      try {
        const ds = JSON.parse(chu);
        for (const r of muc === 'tra' ? ds : [ds]) { c._da?.set(r.id, r.v); nhan(r); }
        if (muc === 'tra') xong();
      } catch {}
    });
  }
  document.addEventListener('visibilitychange', () => { if (!document.hidden) khach.forEach(c => !c.connected && c.reconnect()); });
}

/* ---------- Nghiệp vụ hàng chờ ---------- */
const kyNay = () => KHO.get('ky')?.ky || 1;
const quay = () => KHO.get('quay')?.ds || QUAY_GOC;
const ve = () => [...KHO.values()].filter(r => r.dv && r.ky === kyNay());
const lay = id => { const t = KHO.get(id); return t && t.dv && t.ky === kyNay() ? t : null; };
const dangGoi = q => ve().filter(t => t.st === 'goi' && t.q === q).sort((a, b) => b.gseq - a.gseq)[0];
const maxCua = (ds, f) => ds.reduce((m, t) => Math.max(m, f(t) || 0), 0);

// Người ưu tiên được mời trước, nhưng sau hai lượt ưu tiên liên tiếp sẽ mời một người đang chờ thường.
function hangCho(q) {
  const tat = ve();
  const cho = tat.filter(t => t.st === 'cho' && t.q === q).sort((a, b) => a.seq - b.seq || (a.id < b.id ? -1 : 1));
  const ut = cho.filter(t => t.ut), th = cho.filter(t => !t.ut), kq = [];
  let lien = 0;
  for (const t of tat.filter(t => t.gq === q && t.gseq).sort((a, b) => b.gseq - a.gseq)) { if (t.ut) lien++; else break; }
  while (ut.length || th.length) {
    if (ut.length && (lien < 2 || !th.length)) { kq.push(ut.shift()); lien++; } else { kq.push(th.shift()); lien = 0; }
  }
  return kq;
}
function chonQuay(dv, tru) {
  const mo = SO_QUAY.filter(n => n !== tru && !quay()[n].dong && quay()[n].dv.includes(dv));
  return mo.map(n => [n, hangCho(n).length + (dangGoi(n) ? 1 : 0)]).sort((a, b) => a[1] - b[1] || a[0] - b[0])[0]?.[0] || 0;
}
const cuoiHang = () => maxCua(ve(), t => t.seq) + 1;
function taoSo({ dv, ten, ns, ut, nguon }) {
  const t = { id: 't-' + [...crypto.getRandomValues(new Uint8Array(8))].map(b => (b % 36).toString(36)).join(''), ky: kyNay(), dv,
    so: maxCua(ve().filter(x => x.dv === dv), x => x.so) + 1, ten: ten.trim().slice(0, 60), ns: ns || '', ut: ut || '', q: chonQuay(dv), st: 'cho', seq: cuoiHang(), tao: Date.now(), nguon };
  ghi(t);
  // Hai người bấm cùng lúc có thể trùng số: người có mã nhỏ hơn giữ số, người còn lại nhận số kế tiếp.
  const xet = () => {
    const toi = KHO.get(t.id), cung = ve().filter(x => x.dv === dv && x.id !== t.id);
    if (toi?.st === 'cho' && cung.some(x => x.so === toi.so && x.id < toi.id)) ghi({ ...toi, so: maxCua(cung, x => x.so) + 1 });
  };
  nghe.push(xet); setTimeout(() => nghe.splice(nghe.indexOf(xet), 1), 8000);
  return t.id;
}
const goi = (t, q) => ghi({ ...t, st: 'goi', q, gq: q, gseq: maxCua(ve(), x => x.gseq) + 1, lan: (t.lan || 0) + 1, goiLuc: Date.now() });
const goiTiep = q => { const t = hangCho(q)[0]; if (t) goi(t, q); return t; };
const chuyen = (t, q) => { if (t.q !== q || t.st !== 'cho') ghi({ ...t, st: 'cho', q, seq: cuoiHang(), tuQuay: t.q }); };
function dongMo(q) {
  const ds = structuredClone(quay()); ds[q].dong = !ds[q].dong;
  ghi({ id: 'quay', ds });
  if (ds[q].dong) hangCho(q).forEach(t => ghi({ ...t, q: chonQuay(t.dv, q), tuQuay: q }));
  else hangCho(0).filter(t => ds[q].dv.includes(t.dv)).forEach(t => ghi({ ...t, q }));
}
function goiYCanBang() {
  let tot = null;
  for (const a of SO_QUAY) for (const b of SO_QUAY) {
    if (a === b || quay()[b].dong) continue;
    const ha = hangCho(a), hb = hangCho(b), lech = ha.length - hb.length;
    const duoc = ha.filter(t => quay()[b].dv.includes(t.dv) && !t.ut).slice(-Math.floor(lech / 2));
    if (lech >= 3 && duoc.length && (!tot || lech > tot.lech)) tot = { a, b, na: ha.length, nb: hb.length, ds: duoc, lech };
  }
  return tot;
}
const HO = ['Nguyễn', 'Trần', 'Lê', 'Phạm', 'Võ', 'Đặng', 'Bùi', 'Hồ'], DEM = ['Văn', 'Thị', 'Minh', 'Thanh', 'Ngọc', 'Hữu'], TEN = ['An', 'Bình', 'Châu', 'Dũng', 'Khoa', 'Lan', 'Mai', 'Phúc', 'Quang', 'Thảo', 'Vinh'];
const mot = a => a[Math.floor(Math.random() * a.length)];
const nguoiMau = () => ({ ten: `${mot(HO)} ${mot(DEM)} ${mot(TEN)}`, ns: String(1955 + Math.floor(Math.random() * 48)) });
function duLieuMau() {
  'AABAEEEEDCBAEEFGHA'.split('').forEach((dv, i) => {
    const uu = i === 3 ? UU_TIEN[1] : i === 10 ? UU_TIEN[2] : '';
    taoSo({ dv, ...nguoiMau(), ...(i === 3 ? { ns: '1948' } : i === 10 ? { ten: 'Lê Thị Mai', ns: '1996' } : {}), ut: uu, nguon: 'mau' });
  });
}
function datLai() {
  const cu = [...KHO.values()].filter(r => r.dv);
  ghi({ id: 'ky', ky: kyNay() + 1 });
  ghi({ id: 'quay', ds: QUAY_GOC });
  cu.forEach(t => { KHO.delete(t.id); khach.forEach(c => c.connected && c.publish(GOC + t.id, '', { retain: true, qos: 1 })); });
  luuMay(); baoDoi();
}

/* ---------- Giao diện chung ---------- */
function trangThaiMang(el) {
  const f = () => { el.className = 'mang ' + (ketNoi.noi ? 'ok' : 'cho'); el.textContent = ketNoi.noi ? 'Đã kết nối' : 'Đang kết nối'; };
  nghe.push(f); f();
}
let amThanh;
function chuong() {
  try {
    amThanh ||= new (window.AudioContext || window.webkitAudioContext)(); amThanh.resume();
    [[660, 0], [880, .22], [1100, .44]].forEach(([hz, d]) => {
      const o = amThanh.createOscillator(), g = amThanh.createGain(), t = amThanh.currentTime + d;
      o.frequency.value = hz; g.gain.setValueAtTime(.0001, t); g.gain.exponentialRampToValueAtTime(.35, t + .03); g.gain.exponentialRampToValueAtTime(.0001, t + .5);
      o.connect(g).connect(amThanh.destination); o.start(t); o.stop(t + .55);
    });
  } catch {}
}
function veQR(el, url) {
  const q = qrcode(0, 'M'); q.addData(url); q.make();
  el.innerHTML = q.createSvgTag({ cellSize: 4, margin: 8, scalable: true });
}
const URL_LAY_SO = new URL('./', location.href).href;
